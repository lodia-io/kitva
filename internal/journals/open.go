package journals

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/url"
	"regexp"
	"slices"
	"strings"

	"go.kitva.io/kitva/internal/journals/dynamodb"
	"go.kitva.io/kitva/internal/journals/file"
	"go.kitva.io/kitva/internal/journals/mem"
	"go.kitva.io/kitva/internal/journals/s3"
	"go.kitva.io/kitva/journal"
	"go.kitva.io/kitva/journal/remote"
)

// takes lists the parameters each scheme takes besides prefix, which every scheme takes.
var takes = map[string][]string{
	"s3":       {"endpoint", "profile", "region"},
	"dynamodb": {"bucket", "endpoint", "bucket_endpoint", "profile", "region"},
	"file":     nil,
	"mem":      nil,
	"unix":     nil,
}

// URL is a journal's URL, parsed and checked by Parse before any store is reached.
type URL struct {
	Scheme string
	// Name is the bucket, the table, the directory or the socket's path; empty for mem.
	Name string
	// Prefix is Kitva's prefix in the journal: empty, or ending in a slash.
	Prefix string
	// Params holds the other parameters the URL carries, none of them empty.
	Params map[string]string
}

// maxPrefix holds <namespace>/<name>/ of two DNS labels, and leaves journal.MaxName room for the names behind it.
const maxPrefix = 128

var validPrefix = regexp.MustCompile(`^([A-Za-z0-9_-][A-Za-z0-9._-]*/)+$`)

// Parse checks raw, a URL as `kitva run --journal` takes it:
//
//	s3://<bucket>                endpoint, profile, region
//	dynamodb://<table>           bucket (required), endpoint, bucket_endpoint, profile, region
//	file:///<directory>
//	mem://                       each open is a store of its own
//	unix:///<socket>
//
// each with the parameter prefix. It refuses what url.URL would let through to the wrong journal: a path on a scheme
// that takes none, a host or an empty path where the path is the journal, a query it cannot read, a fragment, which
// can swallow the query, a repeated parameter, user information, an opaque URL, and a prefix with a name no journal
// is asked to hold.
func Parse(raw string) (*URL, error) {
	refuse := func(format string, args ...any) error {
		return fmt.Errorf("journal %q: %s", raw, fmt.Sprintf(format, args...))
	}
	if strings.Contains(raw, "#") {
		return nil, refuse("a fragment can swallow the query")
	}
	u, err := url.Parse(raw)
	if err != nil {
		return nil, err
	}
	allowed, ok := takes[u.Scheme]
	switch {
	case !ok:
		return nil, refuse("unknown scheme %q, want s3, dynamodb, file, mem or unix", u.Scheme)
	case u.Opaque != "":
		return nil, refuse("an opaque URL, want %s://", u.Scheme)
	case u.User != nil:
		return nil, refuse("user information")
	}
	query, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return nil, refuse("the query cannot be read: %v", err)
	}
	j := &URL{Scheme: u.Scheme, Prefix: query.Get("prefix"), Params: map[string]string{}}
	for _, k := range slices.Sorted(maps.Keys(query)) {
		switch {
		case len(query[k]) > 1:
			return nil, refuse("the parameter %q is repeated", k)
		case k != "prefix" && !slices.Contains(allowed, k):
			return nil, refuse("%s:// takes no parameter %q", u.Scheme, k)
		case k != "prefix" && query.Get(k) != "":
			j.Params[k] = query.Get(k)
		}
	}
	if j.Prefix != "" && !strings.HasSuffix(j.Prefix, "/") {
		return nil, refuse("the prefix %q does not end in a slash", j.Prefix)
	}
	if j.Prefix != "" && !validPrefix.MatchString(j.Prefix) {
		return nil, refuse("the prefix %q, whose segments must each be letters, digits, '.', '_' and '-' and not start with a dot", j.Prefix)
	}
	if len(j.Prefix) > maxPrefix {
		return nil, refuse("a prefix of %d bytes, more than %d", len(j.Prefix), maxPrefix)
	}
	for segment := range strings.SplitSeq(j.Prefix, "/") {
		if len(segment) > journal.MaxSegment {
			return nil, refuse("a prefix with a segment of %d bytes, more than %d", len(segment), journal.MaxSegment)
		}
	}
	switch u.Scheme {
	case "s3", "dynamodb":
		if u.Path != "" {
			return nil, refuse("a path, which would name a prefix and be dropped: give it as the parameter prefix")
		}
		if u.Host == "" {
			return nil, refuse("no bucket or table after %s://", u.Scheme)
		}
		if u.Scheme == "dynamodb" && j.Params["bucket"] == "" {
			return nil, refuse("a table needs the parameter bucket, for what an item cannot hold")
		}
		j.Name = u.Host
	case "mem":
		if u.Host != "" || u.Path != "" {
			return nil, refuse("mem:// takes no host and no path")
		}
	case "file", "unix":
		if u.Host != "" {
			return nil, refuse("a host, where %s:// takes a path: %s:///<path>", u.Scheme, u.Scheme)
		}
		if u.Path == "" {
			return nil, refuse("an empty path, where %s:// takes %s:///<path>", u.Scheme, u.Scheme)
		}
		j.Name = u.Path
	}
	return j, nil
}

// Journal names the journal without its prefix, which Kitva's tenants share: two URLs that differ only in their
// prefix or in the order of their parameters give the same string.
func (u *URL) Journal() string {
	s := u.Scheme + "://" + u.Name
	if len(u.Params) > 0 {
		q := url.Values{}
		for k, v := range u.Params {
			q.Set(k, v)
		}
		s += "?" + q.Encode()
	}
	return s
}

// Opened is a journal opened from a URL.
type Opened struct {
	journal.Journal
	// Provider is what the provider on a unix:// URL answered to Info; it is the zero value for any other URL.
	Provider remote.Provider
	closer   io.Closer
}

// Close releases what Open acquired, which is a connection or a directory for unix:// and file://.
func (o *Opened) Close() error {
	if o.closer == nil {
		return nil
	}
	return o.closer.Close()
}

// Open opens the journal u names, each time anew: a mem:// journal is a store of its own. It fails when the store
// cannot be reached, a unix:// journal when the provider on the socket does not serve kitva.journal.v1, which is
// remote.ErrUnimplemented in the error, and a file:// journal, before it writes anything, when the log of u's prefix
// belongs to another user than this process's, which is not root.
func Open(ctx context.Context, u *URL) (*Opened, error) {
	switch u.Scheme {
	case "mem":
		return &Opened{Journal: mem.New()}, nil
	case "file":
		if err := file.CheckOwner(u.Name, u.Prefix); err != nil {
			return nil, err
		}
		j, err := file.New(u.Name)
		if err != nil {
			return nil, err
		}
		return &Opened{Journal: j, closer: j}, nil
	case "s3":
		j, err := s3.New(ctx, u.Params["endpoint"], u.Params["region"], u.Params["profile"], u.Name)
		if err != nil {
			return nil, err
		}
		return &Opened{Journal: j}, nil
	case "dynamodb":
		bucket, err := s3.New(ctx, u.Params["bucket_endpoint"], u.Params["region"], u.Params["profile"], u.Params["bucket"])
		if err != nil {
			return nil, err
		}
		j, err := dynamodb.New(ctx, u.Name, u.Params["endpoint"], u.Params["region"], u.Params["profile"], bucket)
		if err != nil {
			return nil, err
		}
		return &Opened{Journal: j}, nil
	case "unix":
		c, err := remote.Dial(ctx, u.Name)
		if err != nil {
			return nil, err
		}
		return &Opened{Journal: c, Provider: c.Provider(), closer: c}, nil
	}
	return nil, errors.New("journals: unknown scheme " + u.Scheme)
}

package journals

import (
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"

	"go.kitva.io/kitva/internal/journals/dynamodb"
	"go.kitva.io/kitva/internal/journals/file"
	"go.kitva.io/kitva/internal/journals/mem"
	"go.kitva.io/kitva/internal/journals/s3"
	"go.kitva.io/kitva/journal"
	"go.kitva.io/kitva/journal/remote"
)

func params(kv ...string) map[string]string {
	m := map[string]string{}
	for i := 0; i < len(kv); i += 2 {
		m[kv[i]] = kv[i+1]
	}
	return m
}

func TestParseTakesEachURLOfTheTable(t *testing.T) {
	for _, c := range []struct {
		raw  string
		want URL
	}{
		{"s3://tenants", URL{"s3", "tenants", "", params()}},
		{"s3://tenants?prefix=t1/", URL{"s3", "tenants", "t1/", params()}},
		{"s3://tenants?prefix=", URL{"s3", "tenants", "", params()}},
		{"s3://tenants?prefix=a/b/&endpoint=http://bucket:9000&region=us-east-1", URL{"s3", "tenants", "a/b/", params("endpoint", "http://bucket:9000", "region", "us-east-1")}},
		{"s3://tenants?prefix=t1/&profile=other", URL{"s3", "tenants", "t1/", params("profile", "other")}},
		{"s3://tenants?endpoint=", URL{"s3", "tenants", "", params()}},
		{"s3://kitva--use1-az4--x-s3?prefix=t1/", URL{"s3", "kitva--use1-az4--x-s3", "t1/", params()}},
		{"dynamodb://kitva?bucket=large", URL{"dynamodb", "kitva", "", params("bucket", "large")}},
		{"dynamodb://kitva?bucket=large&prefix=t1/&endpoint=http://db:8000&bucket_endpoint=http://bucket:9000&region=eu-north-1",
			URL{"dynamodb", "kitva", "t1/", params("bucket", "large", "endpoint", "http://db:8000", "bucket_endpoint", "http://bucket:9000", "region", "eu-north-1")}},
		{"file:///var/lib/kitva", URL{"file", "/var/lib/kitva", "", params()}},
		{"file:///var/lib/kitva?prefix=t1/", URL{"file", "/var/lib/kitva", "t1/", params()}},
		{"file:///var/lib/a%20b", URL{"file", "/var/lib/a b", "", params()}},
		{"mem://", URL{"mem", "", "", params()}},
		{"mem://?prefix=t1/", URL{"mem", "", "t1/", params()}},
		{"unix:///run/kitva/journal.sock?prefix=t1/", URL{"unix", "/run/kitva/journal.sock", "t1/", params()}},
		{"S3://tenants", URL{"s3", "tenants", "", params()}},
	} {
		got, err := Parse(c.raw)
		if err != nil {
			t.Errorf("Parse(%q): %v", c.raw, err)
			continue
		}
		if !reflect.DeepEqual(*got, c.want) {
			t.Errorf("Parse(%q) = %+v, want %+v", c.raw, *got, c.want)
		}
	}
}

func TestParseRefusesAPrefixWithANameNoJournalIsAskedToHold(t *testing.T) {
	for _, journal := range []string{"s3://tenants?", "dynamodb://tenants?bucket=bodies&", "file:///var/lib/kitva?", "mem://?", "unix:///run/kitva/journal.sock?"} {
		for _, prefix := range []string{"/", "/t1/", "t1//", "a//b/", ".t1/", "a/.b/", "../", "t!/", "t 1/", "t%251/", "t*/", "t%C3%A9/", "t%00/"} {
			if u, err := Parse(journal + "prefix=" + prefix); err == nil || !strings.Contains(err.Error(), "segments") {
				t.Errorf("%sprefix=%s: %+v, %v, want a refusal that names its segments", journal, prefix, u, err)
			}
		}
		for _, prefix := range []string{"", "t1/", "T1/", "a.b/c_d/e-f/", "_a/-b/0/"} {
			if u, err := Parse(journal + "prefix=" + prefix); err != nil || u.Prefix != prefix {
				t.Errorf("%sprefix=%s: %+v, %v", journal, prefix, u, err)
			}
		}
	}
}

func TestParseRefusesAPrefixOrASegmentOfOneThatIsTooLong(t *testing.T) {
	for _, journal := range []string{"s3://tenants?", "dynamodb://tenants?bucket=bodies&", "file:///var/lib/kitva?", "mem://?", "unix:///run/kitva/journal.sock?"} {
		for prefix, says := range map[string]string{
			strings.Repeat("t", 64) + "/" + strings.Repeat("u", 63) + "/": "a prefix of 129 bytes, more than 128",
			strings.Repeat("t/", 200):                                     "a prefix of 400 bytes, more than 128",
			strings.Repeat("t", 101) + "/":                                "a segment of 101 bytes, more than 100",
			"t/" + strings.Repeat("u", 101) + "/v/":                       "a segment of 101 bytes, more than 100",
		} {
			if u, err := Parse(journal + "prefix=" + prefix); err == nil || !strings.Contains(err.Error(), says) {
				t.Errorf("%sprefix of %d bytes: %+v, %v, want a refusal that says %q", journal, len(prefix), u, err, says)
			}
		}
		for _, prefix := range []string{strings.Repeat("t", 100) + "/", strings.Repeat("T", 63) + "/" + strings.Repeat("u", 63) + "/"} {
			if u, err := Parse(journal + "prefix=" + prefix); err != nil || u.Prefix != prefix {
				t.Errorf("%sprefix of %d bytes: %+v, %v", journal, len(prefix), u, err)
			}
		}
	}
}

func TestParseRefusesWhatWouldReachTheWrongJournal(t *testing.T) {
	for _, c := range []struct{ raw, why string }{
		{"", "unknown scheme"},
		{"tenants", "unknown scheme"},
		{"gopher://tenants", "unknown scheme"},
		{"s3express://kitva--use1-az4--x-s3", "unknown scheme"},
		{"http://tenants", "unknown scheme"},
		{"file://?prefix=t1/", "empty path"},
		{"file://", "empty path"},
		{"unix://", "empty path"},
		{"file://t1", "a host"},
		{"file://host/var/lib/kitva", "a host"},
		{"unix://run/kitva.sock", "a host"},
		{"mem://t1", "no host and no path"},
		{"mem:///t1", "no host and no path"},
		{"s3://tenants/t1/", "a path"},
		{"s3://tenants/", "a path"},
		{"dynamodb://kitva/t1?bucket=large", "a path"},
		{"s3://", "no bucket or table"},
		{"s3:///t1", "a path"},
		{"dynamodb://?bucket=large", "no bucket or table"},
		{"file:///var/lib/kitva?endpoint=http://bucket:9000", "takes no parameter"},
		{"file:///var/lib/kitva?region=eu-north-1", "takes no parameter"},
		{"file:///var/lib/kitva?profile=other", "takes no parameter"},
		{"mem://?bucket=large", "takes no parameter"},
		{"unix:///run/kitva.sock?endpoint=x", "takes no parameter"},
		{"s3://tenants?bucket=large", "takes no parameter"},
		{"s3://tenants?bucket_endpoint=x", "takes no parameter"},
		{"s3://tenants?colour=red", "takes no parameter"},
		{"dynamodb://kitva?bucket=large&table=x", "takes no parameter"},
		{"dynamodb://kitva", "needs the parameter bucket"},
		{"dynamodb://kitva?prefix=t1/", "needs the parameter bucket"},
		{"dynamodb://kitva?bucket=", "needs the parameter bucket"},
		{"s3://tenants?prefix=t1", "does not end in a slash"},
		{"file:///var/lib/kitva?prefix=t1", "does not end in a slash"},
		{"s3://tenants?prefix=%zz", "the query cannot be read"},
		{"s3://tenants?prefix=t1/;region=x", "the query cannot be read"},
		{"s3://tenants?prefix=a/&prefix=b/", "is repeated"},
		{"s3://tenants?region=a&region=a", "is repeated"},
		{"s3://tenants#t1", "fragment"},
		{"s3://tenants#?prefix=t1/", "fragment"},
		{"s3://tenants?prefix=t1/#", "fragment"},
		{"s3://user:secret@tenants", "user information"},
		{"s3://user@tenants?prefix=t1/", "user information"},
		{"s3:tenants", "opaque"},
		{"file:var/lib/kitva", "opaque"},
	} {
		got, err := Parse(c.raw)
		switch {
		case err == nil:
			t.Errorf("Parse(%q) = %+v, want a refusal for %q", c.raw, *got, c.why)
		case !strings.Contains(err.Error(), c.why):
			t.Errorf("Parse(%q): %v, want a refusal for %q", c.raw, err, c.why)
		}
	}
}

func TestTwoURLsNameOneJournalWhenOnlyTheirPrefixOrTheOrderOfTheirParametersDiffer(t *testing.T) {
	same := [][]string{
		{"s3://tenants?prefix=t1/", "s3://tenants?prefix=t2/", "s3://tenants", "s3://tenants?prefix=t1/&endpoint="},
		{"s3://tenants?endpoint=http://b:9000&region=us-east-1&prefix=t1/", "s3://tenants?prefix=t2/&region=us-east-1&endpoint=http://b:9000"},
		{"dynamodb://kitva?bucket=large&region=r&prefix=a/", "dynamodb://kitva?prefix=b/&region=r&bucket=large"},
		{"file:///var/lib/kitva?prefix=a/", "file:///var/lib/kitva?prefix=b/"},
		{"unix:///run/kitva.sock?prefix=a/", "unix:///run/kitva.sock"},
	}
	for _, group := range same {
		want, err := Parse(group[0])
		if err != nil {
			t.Fatal(err)
		}
		for _, raw := range group[1:] {
			got, err := Parse(raw)
			if err != nil {
				t.Fatal(err)
			}
			if got.Journal() != want.Journal() {
				t.Errorf("%q is %q, and %q is %q, which are one journal", group[0], want.Journal(), raw, got.Journal())
			}
		}
	}
	for _, pair := range [][2]string{
		{"s3://tenants", "s3://other"},
		{"s3://tenants", "s3://tenants?endpoint=http://b:9000"},
		{"s3://tenants?region=a", "s3://tenants?region=b"},
		{"s3://tenants", "dynamodb://tenants?bucket=tenants"},
		{"dynamodb://kitva?bucket=a", "dynamodb://kitva?bucket=b"},
		{"file:///a", "file:///b"},
		{"file:///a", "unix:///a"},
	} {
		a, err := Parse(pair[0])
		if err != nil {
			t.Fatal(err)
		}
		b, err := Parse(pair[1])
		if err != nil {
			t.Fatal(err)
		}
		if a.Journal() == b.Journal() {
			t.Errorf("%q and %q are two journals, and both are %q", pair[0], pair[1], a.Journal())
		}
	}
}

func parsed(t *testing.T, raw string) *URL {
	t.Helper()
	u, err := Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	return u
}

func TestEachOpenOfMemoryIsAStoreOfItsOwn(t *testing.T) {
	u := parsed(t, "mem://?prefix=t1/")
	a, err := Open(t.Context(), u)
	if err != nil {
		t.Fatal(err)
	}
	b, err := Open(t.Context(), u)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Create(t.Context(), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := b.Get(t.Context(), "k"); !errors.Is(err, journal.ErrNotFound) {
		t.Fatalf("a get of a key the other store holds: %v", err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestADirectoryIsOpenedAndClosed(t *testing.T) {
	root := t.TempDir()
	opened, err := Open(t.Context(), parsed(t, "file://"+root+"?prefix=t1/"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := opened.Create(t.Context(), "t1/k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if data, _, err := opened.Get(t.Context(), "t1/k"); err != nil || string(data) != "v" {
		t.Fatalf("get: %q %v", data, err)
	}
	if _, err := os.Stat(filepath.Join(root, "t1", "k")); err != nil {
		t.Fatalf("the key is not under the root: %v", err)
	}
	if err := opened.Close(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := opened.Get(t.Context(), "t1/k"); err == nil {
		t.Fatal("a get after Close answered nil")
	}
}

func TestADirectoryThatDoesNotExistIsNotOpened(t *testing.T) {
	if _, err := Open(t.Context(), parsed(t, "file://"+filepath.Join(t.TempDir(), "none"))); err == nil {
		t.Fatal("Open of a directory that does not exist answered nil")
	}
}

func TestADirectoryWhoseLogIsAnotherUsersIsRefusedBeforeAnythingIsWritten(t *testing.T) {
	mine := t.TempDir()
	if err := os.MkdirAll(filepath.Join(mine, "t1", "log"), 0o700); err != nil {
		t.Fatal(err)
	}
	opened, err := Open(t.Context(), parsed(t, "file://"+mine+"?prefix=t1/"))
	if err != nil {
		t.Fatalf("a directory whose log is this process's answered %v", err)
	}
	opened.Close()
	user := os.Geteuid()
	if user != 0 {
		for _, url := range []string{"file:///var", "file:///var?prefix=log/"} {
			_, err := Open(t.Context(), parsed(t, url))
			if says := fmt.Sprintf("/var/log/ belongs to the user 0, and this process runs as %d", user); err == nil || !strings.Contains(err.Error(), says) {
				t.Errorf("%s, whose log or prefix is root's, answered %v, not %q", url, err, says)
			}
		}
		return
	}
	const owner, another = 1000, 1001
	anothers := t.TempDir()
	if err := os.Chmod(filepath.Dir(anothers), 0o755); err != nil {
		t.Fatal(err)
	}
	err = errors.Join(os.MkdirAll(filepath.Join(anothers, "t1", "log"), 0o777), os.MkdirAll(filepath.Join(anothers, "!t2", "log"), 0o777),
		os.Mkdir(filepath.Join(anothers, "b1"), 0o777), os.Mkdir(filepath.Join(anothers, ".tmp"), 0o777),
		os.WriteFile(filepath.Join(anothers, "t1", "lock"), []byte("lock"), 0o666), os.WriteFile(filepath.Join(anothers, ".tmp", "staged"), nil, 0o666))
	err = errors.Join(err, filepath.WalkDir(anothers, func(name string, _ fs.DirEntry, err error) error {
		return errors.Join(err, os.Chown(name, owner, owner), os.Chmod(name, 0o777))
	}))
	if err != nil {
		t.Fatal(err)
	}
	held := func() string {
		t.Helper()
		lock, err := os.Stat(filepath.Join(anothers, "t1", "lock"))
		if err != nil {
			t.Fatal(err)
		}
		staged, err := os.ReadDir(filepath.Join(anothers, ".tmp"))
		if err != nil {
			t.Fatal(err)
		}
		its := lock.Sys().(*syscall.Stat_t)
		return fmt.Sprintf("t1/lock %d:%d %v, .tmp/ %v", its.Uid, its.Gid, lock.Mode(), staged)
	}
	before := held()
	if err := errors.Join(syscall.Setegid(another), syscall.Seteuid(another)); err != nil {
		t.Fatal(err)
	}
	refused := map[string]error{}
	for _, prefix := range []string{"t1/", "T2/", "b1/"} {
		_, refused[prefix] = Open(t.Context(), parsed(t, "file://"+anothers+"?prefix="+prefix))
	}
	if err := errors.Join(syscall.Seteuid(0), syscall.Setegid(0)); err != nil {
		t.Fatal(err)
	}
	for prefix, dir := range map[string]string{"t1/": "t1/log", "T2/": "!t2/log", "b1/": "b1"} {
		if says := fmt.Sprintf("%s/%s/ belongs to the user %d, and this process runs as %d", anothers, dir, owner, another); refused[prefix] == nil || !strings.Contains(refused[prefix].Error(), says) {
			t.Errorf("the prefix %s of another user answered %v, not %q", prefix, refused[prefix], says)
		}
	}
	if after := held(); after != before {
		t.Errorf("the refused open left %s, where there was %s", after, before)
	}
	opened, err = Open(t.Context(), parsed(t, "file://"+anothers+"?prefix=t1/"))
	if err != nil {
		t.Fatalf("root's open of a directory whose log is another user's answered %v", err)
	}
	opened.Close()
}

func TestTheOpenLooksAtThePrefixsLastDirectoryThroughTheJournalsRootAndRefusesWhatItCannotSee(t *testing.T) {
	if err := file.CheckOwner("/", ""); err != nil {
		t.Errorf("the empty prefix on root's /, whose log is not there, answered %v", err)
	}
	if err := file.CheckOwner("/", "var/kitva-none/"); err != nil {
		t.Errorf("a prefix whose own directory is not there, under root's /var, answered %v", err)
	}
	if os.Geteuid() != 0 {
		base, err := filepath.EvalSymlinks(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		err = errors.Join(os.MkdirAll(filepath.Join(base, "x", "sub"), 0o700), os.MkdirAll(filepath.Join(base, "x", "real", "log"), 0o700), os.MkdirAll(filepath.Join(base, "a"), 0o700),
			os.Symlink(filepath.Join(base, "x", "sub"), filepath.Join(base, "a", "link")), os.Symlink("/var", filepath.Join(base, "a", "real")))
		if err != nil {
			t.Fatal(err)
		}
		if err := file.CheckOwner(base+"/a/link/../real", ""); err != nil {
			t.Errorf("the owner of the log that the journal at a/link/../real opens answered %v", err)
		}
		return
	}
	const owner, another = 1000, 1001
	base := t.TempDir()
	if err := os.Chmod(filepath.Dir(base), 0o755); err != nil {
		t.Fatal(err)
	}
	var err error
	for dir, uid := range map[string]int{"e": owner, "j": owner, "j/x": owner, "j/x/y": another, "j/z": owner, "j/z/log": another, "q": owner, "q/k": owner} {
		name := filepath.Join(base, dir)
		err = errors.Join(err, os.MkdirAll(name, 0o777), os.Chown(name, uid, uid), os.Chmod(name, 0o777))
	}
	if err == nil {
		err = os.Chmod(filepath.Join(base, "q", "k"), 0o700)
	}
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(syscall.Setegid(another), syscall.Seteuid(another)); err != nil {
		t.Fatal(err)
	}
	answers := map[string]error{
		"the empty prefix on a root of another user, without a log": file.CheckOwner(base+"/e", ""),
		"x/y/, its own, under x/ of another user":                   file.CheckOwner(base+"/j", "x/y/"),
		"z/ of another user, whose log is its own":                  file.CheckOwner(base+"/j", "z/"),
	}
	unseen := file.CheckOwner(base+"/q", "k/")
	if err := errors.Join(syscall.Seteuid(0), syscall.Setegid(0)); err != nil {
		t.Fatal(err)
	}
	if unseen == nil {
		t.Errorf("k/ of another user, of 0700, whose log it cannot see, answered nil")
	}
	for row, err := range answers {
		if err != nil {
			t.Errorf("%s answered %v", row, err)
		}
	}
}

func TestASocketIsDialedAndNamesItsProvider(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "kitva")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	socket := filepath.Join(dir, "j.sock")
	l, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan error, 1)
	m := mem.New()
	go func() {
		served <- remote.Serve(t.Context(), l, "provider", "v1", func() (journal.Journal, string) { return m, "store" })
	}()
	t.Cleanup(func() {
		if err := <-served; err != nil {
			t.Errorf("serve: %v", err)
		}
	})
	opened, err := Open(t.Context(), parsed(t, "unix://"+socket+"?prefix=t1/"))
	if err != nil {
		t.Fatal(err)
	}
	if got := opened.Provider; got.Name != "provider" || got.Version != "v1" || got.Store != "store" {
		t.Errorf("Provider = %+v", got)
	}
	if _, err := opened.Create(t.Context(), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := m.Get(t.Context(), "k"); err != nil {
		t.Errorf("the key is not in the store behind the socket: %v", err)
	}
	if err := opened.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestABucketAndATableAreOpenedWithNoStoreReached(t *testing.T) {
	none := filepath.Join(t.TempDir(), "none")
	t.Setenv("AWS_CONFIG_FILE", none)
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", none)
	t.Setenv("AWS_ACCESS_KEY_ID", "kitva")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "kitva")
	t.Setenv("AWS_REGION", "eu-north-1")
	bucket, err := Open(t.Context(), parsed(t, "s3://tenants?endpoint=http://127.0.0.1:1&region=us-east-1&prefix=t1/"))
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := bucket.Journal.(*s3.Journal); !ok {
		t.Errorf("s3:// opened %T", bucket.Journal)
	}
	table, err := Open(t.Context(), parsed(t, "dynamodb://kitva?bucket=large&endpoint=http://127.0.0.1:1&bucket_endpoint=http://127.0.0.1:2&region=us-east-1"))
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := table.Journal.(*dynamodb.Journal); !ok {
		t.Errorf("dynamodb:// opened %T", table.Journal)
	}
}

func TestAProfileGivesEveryClientOfAURLItsCredentialsAndTheRegionNobodyElseNames(t *testing.T) {
	signed := func(t *testing.T) (*httptest.Server, func() []string) {
		var mu sync.Mutex
		var by []string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			scope := regexp.MustCompile(`Credential=([^/]*)/[0-9]*/([^/]*)/`).FindStringSubmatch(r.Header.Get("Authorization"))
			mu.Lock()
			by = append(by, strings.Join(scope[1:], " "))
			mu.Unlock()
			w.WriteHeader(http.StatusForbidden)
		}))
		t.Cleanup(srv.Close)
		return srv, func() []string {
			mu.Lock()
			defer mu.Unlock()
			return slices.Compact(slices.Clone(by))
		}
	}
	credentials := filepath.Join(t.TempDir(), "credentials")
	if err := os.WriteFile(credentials, []byte("[other]\naws_access_key_id = others\naws_secret_access_key = s\nregion = eu-west-3\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AWS_CONFIG_FILE", filepath.Join(t.TempDir(), "none"))
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", credentials)
	t.Setenv("AWS_PROFILE", "")
	t.Setenv("AWS_ACCESS_KEY_ID", "environments")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "s")
	t.Setenv("AWS_DEFAULT_REGION", "")
	for _, c := range []struct{ environment, params, want string }{
		{"", "&region=us-east-1", "environments us-east-1"},
		{"", "&profile=other", "others eu-west-3"},
		{"eu-north-1", "&profile=other", "others eu-north-1"},
		{"eu-north-1", "&profile=other&region=us-east-1", "others us-east-1"},
	} {
		t.Setenv("AWS_REGION", c.environment)
		bucket, bucketBy := signed(t)
		table, tableBy := signed(t)
		for _, raw := range []string{"s3://tenants?endpoint=" + bucket.URL, "dynamodb://kitva?bucket=large&endpoint=" + table.URL + "&bucket_endpoint=" + bucket.URL} {
			j, err := Open(t.Context(), parsed(t, raw+c.params))
			if err != nil {
				t.Fatal(err)
			}
			_, _, _ = j.Get(t.Context(), "t/lock")
			_, _ = j.Create(t.Context(), "t/large", make([]byte, 1<<20))
		}
		if want := []string{c.want}; !slices.Equal(bucketBy(), want) || !slices.Equal(tableBy(), want) {
			t.Errorf("AWS_REGION=%s and %s: the bucket was asked by %q and the table by %q, want %q", c.environment, c.params, bucketBy(), tableBy(), want)
		}
	}
	for _, raw := range []string{"s3://tenants?profile=none", "dynamodb://kitva?bucket=large&profile=none"} {
		if _, err := Open(t.Context(), parsed(t, raw)); err == nil || !strings.Contains(err.Error(), "none") {
			t.Errorf("%s: %v, want an error that names the profile", raw, err)
		}
	}
}

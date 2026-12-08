package s3

import (
	"crypto/sha256"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"go.kitva.io/kitva/journal"
)

type answer struct {
	status int
	code   string
}

type fake struct {
	t         *testing.T
	mu        sync.Mutex
	objects   map[string][]byte
	answers   map[string]answer
	dropped   map[string]bool
	denied    map[string]bool
	pageSize  int
	tokenless bool
}

func newFake(t *testing.T) *fake {
	return &fake{
		t:        t,
		objects:  map[string][]byte{},
		answers:  map[string]answer{},
		dropped:  map[string]bool{},
		denied:   map[string]bool{},
		pageSize: 2,
	}
}

func (f *fake) journal() *Journal {
	srv := httptest.NewServer(f)
	f.t.Cleanup(srv.Close)
	f.t.Setenv("AWS_ACCESS_KEY_ID", "key")
	f.t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
	f.t.Setenv("AWS_REGION", "us-east-1")
	f.t.Setenv("AWS_PROFILE", "")
	f.t.Setenv("AWS_CONFIG_FILE", "/nonexistent")
	f.t.Setenv("AWS_SHARED_CREDENTIALS_FILE", "/nonexistent")
	j, err := New(f.t.Context(), srv.URL, "", "bucket")
	if err != nil {
		f.t.Fatal(err)
	}
	return j
}

func (f *fake) keys() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Sorted(maps.Keys(f.objects))
}

func etag(data []byte) string { return fmt.Sprintf(`"%x"`, sha256.Sum256(data)) }

func reply(w http.ResponseWriter, a answer) {
	if a.code == "" {
		w.WriteHeader(a.status)
		return
	}
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(a.status)
	fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>%s</Code><Message>%s</Message></Error>`, a.code, a.code)
}

func (f *fake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, key, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
	switch {
	case key == "" && r.URL.Query().Has("delete"):
		f.deleteObjects(w, r)
	case key == "" && r.URL.Query().Get("list-type") == "2":
		f.list(w, r)
	case f.answers[key] != answer{}:
		reply(w, f.answers[key])
	case r.Method == http.MethodGet:
		data, ok := f.objects[key]
		if !ok {
			reply(w, answer{http.StatusNotFound, "NoSuchKey"})
			return
		}
		w.Header().Set("ETag", etag(data))
		if _, err := w.Write(data); err != nil {
			f.t.Error(err)
		}
	case r.Method == http.MethodPut:
		f.put(w, r, key)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (f *fake) put(w http.ResponseWriter, r *http.Request, key string) {
	data, err := io.ReadAll(r.Body)
	if err != nil {
		f.t.Error(err)
		return
	}
	old, ok := f.objects[key]
	match := r.Header.Get("If-Match")
	switch {
	case r.Header.Get("If-None-Match") == "*" && ok:
		reply(w, answer{http.StatusPreconditionFailed, "PreconditionFailed"})
		return
	case match != "" && !ok:
		reply(w, answer{http.StatusNotFound, "NoSuchKey"})
		return
	case match != "" && match != etag(old):
		reply(w, answer{http.StatusPreconditionFailed, "PreconditionFailed"})
		return
	}
	f.objects[key] = data
	if f.dropped[key] {
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			f.t.Error(err)
			return
		}
		conn.Close()
		return
	}
	w.Header().Set("ETag", etag(data))
}

type object struct {
	Key string
}

func (f *fake) list(w http.ResponseWriter, r *http.Request) {
	var keys []string
	for key := range f.objects {
		if strings.HasPrefix(key, r.URL.Query().Get("prefix")) && key > r.URL.Query().Get("continuation-token") {
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)
	page := struct {
		XMLName               xml.Name `xml:"ListBucketResult"`
		IsTruncated           bool
		Contents              []object
		NextContinuationToken string `xml:",omitempty"`
	}{IsTruncated: len(keys) > f.pageSize}
	for _, key := range keys[:min(len(keys), f.pageSize)] {
		page.Contents = append(page.Contents, object{key})
	}
	if page.IsTruncated && !f.tokenless {
		page.NextContinuationToken = keys[f.pageSize-1]
	}
	w.Header().Set("Content-Type", "application/xml")
	if err := xml.NewEncoder(w).Encode(page); err != nil {
		f.t.Error(err)
	}
}

func (f *fake) deleteObjects(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Objects []object `xml:"Object"`
		Quiet   bool
	}
	if err := xml.NewDecoder(r.Body).Decode(&req); err != nil {
		f.t.Error(err)
		return
	}
	if !req.Quiet {
		f.t.Error("a DeleteObjects that is not quiet")
	}
	for _, o := range req.Objects {
		if a, ok := f.answers[o.Key]; ok {
			reply(w, a)
			return
		}
	}
	type failure struct {
		Key, Code, Message string
	}
	result := struct {
		XMLName xml.Name  `xml:"DeleteResult"`
		Errors  []failure `xml:"Error"`
	}{}
	for _, o := range req.Objects {
		if f.denied[o.Key] {
			result.Errors = append(result.Errors, failure{o.Key, "AccessDenied", "Access Denied"})
			continue
		}
		delete(f.objects, o.Key)
	}
	w.Header().Set("Content-Type", "application/xml")
	if err := xml.NewEncoder(w).Encode(result); err != nil {
		f.t.Error(err)
	}
}

const (
	refusal  = "refused"
	notFound = "not found"
	notKnown = "not known"
)

func kind(err error) string {
	switch {
	case err == nil:
		return "nil"
	case errors.Is(err, journal.ErrRefused):
		return refusal
	case errors.Is(err, journal.ErrNotFound):
		return notFound
	}
	return notKnown
}

func TestEachCallMapsEachAnswerByItsStatusAndCode(t *testing.T) {
	answers := []struct {
		name     string
		answer   answer
		refused  []string
		notFound []string
	}{
		{"412 PreconditionFailed", answer{http.StatusPreconditionFailed, "PreconditionFailed"}, []string{"Create", "Replace", "Append"}, nil},
		{"409 ConditionalRequestConflict", answer{http.StatusConflict, "ConditionalRequestConflict"}, nil, nil},
		{"503 SlowDown", answer{http.StatusServiceUnavailable, "SlowDown"}, nil, nil},
		{"429 TooManyRequests", answer{http.StatusTooManyRequests, "TooManyRequests"}, nil, nil},
		{"404 NoSuchKey", answer{http.StatusNotFound, "NoSuchKey"}, []string{"Replace"}, []string{"Get", "Read"}},
		{"404 NoSuchBucket", answer{http.StatusNotFound, "NoSuchBucket"}, nil, nil},
		{"404 with no body", answer{http.StatusNotFound, ""}, nil, nil},
	}
	f := newFake(t)
	for i, a := range answers {
		f.answers[fmt.Sprintf("%d/object", i)] = a.answer
		f.answers[entry(fmt.Sprintf("%d/", i), 1)] = a.answer
	}
	j := f.journal()
	ctx := t.Context()
	for i, a := range answers {
		key, log := fmt.Sprintf("%d/object", i), fmt.Sprintf("%d/", i)
		for _, c := range []struct {
			name string
			call func() error
		}{
			{"Get", func() error { _, _, err := j.Get(ctx, key); return err }},
			{"Create", func() error { _, err := j.Create(ctx, key, []byte("v")); return err }},
			{"Replace", func() error { _, err := j.Replace(ctx, key, []byte("v"), `"tag"`); return err }},
			{"Append", func() error { return j.Append(ctx, log, 1, []byte("v")) }},
			{"Read", func() error { _, err := j.Read(ctx, log, 1); return err }},
		} {
			t.Run(c.name+" answered "+a.name, func(t *testing.T) {
				want := notKnown
				if slices.Contains(a.refused, c.name) {
					want = refusal
				}
				if slices.Contains(a.notFound, c.name) {
					want = notFound
				}
				if err := c.call(); kind(err) != want {
					t.Errorf("got %s (%v), want %s", kind(err), err, want)
				}
			})
		}
	}
}

func TestAWriteTheStoreAppliedWhoseAnswerWasDroppedIsNotKnown(t *testing.T) {
	f := newFake(t)
	f.objects["d/replaced"] = []byte("old")
	for _, key := range []string{"d/created", "d/replaced", entry("l/", 1)} {
		f.dropped[key] = true
	}
	j := f.journal()
	ctx := t.Context()
	for _, c := range []struct {
		name  string
		write func() error
		read  func() ([]byte, error)
	}{
		{
			"Create",
			func() error { _, err := j.Create(ctx, "d/created", []byte("new")); return err },
			func() ([]byte, error) { data, _, err := j.Get(ctx, "d/created"); return data, err },
		},
		{
			"Replace",
			func() error { _, err := j.Replace(ctx, "d/replaced", []byte("new"), etag([]byte("old"))); return err },
			func() ([]byte, error) { data, _, err := j.Get(ctx, "d/replaced"); return data, err },
		},
		{
			"Append",
			func() error { return j.Append(ctx, "l/", 1, []byte("new")) },
			func() ([]byte, error) { return j.Read(ctx, "l/", 1) },
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			if err := c.write(); kind(err) != notKnown {
				t.Errorf("got %s (%v), want %s", kind(err), err, notKnown)
			}
			if data, err := c.read(); err != nil || string(data) != "new" {
				t.Errorf("read %q, %v after it; want %q", data, err, "new")
			}
		})
	}
}

func TestDeleteAndTrimOfWhatIsAbsentSucceed(t *testing.T) {
	f := newFake(t)
	f.objects["d/present"] = []byte("v")
	j := f.journal()
	if err := j.Delete(t.Context(), "d/absent", "d/present"); err != nil {
		t.Errorf("Delete: %v", err)
	}
	if err := j.Trim(t.Context(), "l/", 1, 2); err != nil {
		t.Errorf("Trim: %v", err)
	}
	if keys := f.keys(); len(keys) != 0 {
		t.Errorf("left %v", keys)
	}
}

func TestDeleteReturnsTheOneKeyOfSeveralThatWasNotDeleted(t *testing.T) {
	f := newFake(t)
	keys := []string{"d/a", "d/b", "d/c"}
	for _, key := range keys {
		f.objects[key] = []byte("v")
	}
	f.denied["d/b"] = true
	j := f.journal()
	err := j.Delete(t.Context(), keys...)
	if kind(err) != notKnown || !strings.Contains(err.Error(), "d/b") || strings.Contains(err.Error(), "d/a") || strings.Contains(err.Error(), "d/c") {
		t.Errorf("got %s (%v), want %s naming d/b alone", kind(err), err, notKnown)
	}
	if left := f.keys(); !slices.Equal(left, []string{"d/b"}) {
		t.Errorf("left %v, want [d/b]", left)
	}
}

func TestTrimReturnsTheEntryThatWasNotDeleted(t *testing.T) {
	f := newFake(t)
	for index := uint64(1); index <= 3; index++ {
		f.objects[entry("l/", index)] = []byte("v")
	}
	f.denied[entry("l/", 2)] = true
	j := f.journal()
	err := j.Trim(t.Context(), "l/", 1, 2, 3)
	if kind(err) != notKnown || !strings.Contains(err.Error(), entry("l/", 2)) {
		t.Errorf("got %s (%v), want %s naming %s", kind(err), err, notKnown, entry("l/", 2))
	}
	if left := f.keys(); !slices.Equal(left, []string{entry("l/", 2)}) {
		t.Errorf("left %v, want [%s]", left, entry("l/", 2))
	}
}

func objects(f *fake, n int) []string {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("d/%04d", i)
		f.objects[keys[i]] = []byte("v")
	}
	return keys
}

func TestDeleteSendsTheSecondBatchPastAKeyTheFirstDidNotDelete(t *testing.T) {
	f := newFake(t)
	keys := objects(f, 1500)
	f.denied[keys[10]] = true
	j := f.journal()
	err := j.Delete(t.Context(), keys...)
	if kind(err) != notKnown || !strings.Contains(err.Error(), keys[10]) {
		t.Errorf("got %s (%v), want %s naming %s", kind(err), err, notKnown, keys[10])
	}
	if left := f.keys(); !slices.Equal(left, []string{keys[10]}) {
		t.Errorf("left %v, want [%s]", left, keys[10])
	}
}

func TestDeleteReturnsAFailedBatchAndAKeyTheNextBatchDidNotDelete(t *testing.T) {
	f := newFake(t)
	keys := objects(f, 1500)
	f.answers[keys[0]] = answer{http.StatusServiceUnavailable, "SlowDown"}
	f.denied[keys[1200]] = true
	j := f.journal()
	err := j.Delete(t.Context(), keys...)
	if kind(err) != notKnown {
		t.Fatalf("got %s (%v), want %s", kind(err), err, notKnown)
	}
	for _, key := range []string{keys[0], keys[999], keys[1200]} {
		if !strings.Contains(err.Error(), key) {
			t.Errorf("the error does not name %s", key)
		}
	}
	for _, key := range []string{keys[1000], keys[1499]} {
		if strings.Contains(err.Error(), key) {
			t.Errorf("the error names %s, which was deleted", key)
		}
	}
	if left := f.keys(); !slices.Equal(left, append(slices.Clone(keys[:1000]), keys[1200])) {
		t.Errorf("left %d keys, want the first batch's 1000 and %s", len(left), keys[1200])
	}
}

func TestListReturnsEveryPage(t *testing.T) {
	f := newFake(t)
	keys := objects(f, 5)
	j := f.journal()
	got, err := j.List(t.Context(), "d/")
	slices.Sort(got)
	if err != nil || !slices.Equal(got, keys) {
		t.Errorf("got %v, %v, want %v", got, err, keys)
	}
}

func TestListFailsAtATruncatedPageWithoutAContinuationToken(t *testing.T) {
	f := newFake(t)
	objects(f, 5)
	f.tokenless = true
	j := f.journal()
	if got, err := j.List(t.Context(), "d/"); kind(err) != notKnown {
		t.Errorf("got %v, %s (%v), want %s", got, kind(err), err, notKnown)
	}
}

func TestNewTakesTheRegionAndTheEndpointItIsGiven(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_PROFILE", "")
	t.Setenv("AWS_CONFIG_FILE", "/nonexistent")
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", "/nonexistent")
	j, err := New(t.Context(), "http://127.0.0.1:1", "eu-north-1", "bucket")
	if err != nil {
		t.Fatal(err)
	}
	if o := j.client.Options(); o.Region != "eu-north-1" || o.BaseEndpoint == nil || *o.BaseEndpoint != "http://127.0.0.1:1" || !o.UsePathStyle {
		t.Errorf("region %q, endpoint %v, path style %v", o.Region, o.BaseEndpoint, o.UsePathStyle)
	}
	j, err = New(t.Context(), "", "", "bucket")
	if err != nil {
		t.Fatal(err)
	}
	if o := j.client.Options(); o.Region != "us-east-1" || o.BaseEndpoint != nil || o.UsePathStyle {
		t.Errorf("region %q, endpoint %v, path style %v, want the environment's region and AWS's endpoint", o.Region, o.BaseEndpoint, o.UsePathStyle)
	}
}

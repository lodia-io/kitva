package dynamodb

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	awsdynamodb "github.com/aws/aws-sdk-go-v2/service/dynamodb"

	"go.kitva.io/kitva/internal/journals/mem"
)

type attributes map[string]map[string]string

type request struct {
	Key                       attributes
	Item                      attributes
	ConditionExpression       string
	ExpressionAttributeValues attributes
	ReturnValues              string
	KeyConditionExpression    string
	ProjectionExpression      string
	ConsistentRead            bool
	ExclusiveStartKey         attributes
}

type fault struct {
	typ  string
	drop bool
}

type fake struct {
	mu    sync.Mutex
	items map[[2]string]attributes
	calls map[string]int
	fault func(op, key string) fault
	page  int
}

func (f *fake) count(op string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[op]
}

func (f *fake) setFault(fn func(op, key string) fault) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fault = fn
}

func (f *fake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	op := strings.TrimPrefix(r.Header.Get("X-Amz-Target"), "DynamoDB_20120810.")
	var in request
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		answer(w, http.StatusBadRequest, map[string]string{"__type": "com.amazon.coral.service#SerializationException", "message": err.Error()})
		return
	}
	d, n := in.Key["d"]["S"], in.Key["n"]["S"]
	if in.Item != nil {
		d, n = in.Item["d"]["S"], in.Item["n"]["S"]
	}
	if op == "Query" {
		d = in.ExpressionAttributeValues[":d"]["S"]
	}
	f.mu.Lock()
	f.calls[op]++
	hook := f.fault
	f.mu.Unlock()
	var ft fault
	if hook != nil {
		ft = hook(op, d+n)
	}
	if ft.typ != "" {
		status := http.StatusBadRequest
		if ft.typ == "InternalServerError" {
			status = http.StatusInternalServerError
		}
		answer(w, status, map[string]string{"__type": "com.amazonaws.dynamodb.v20120810#" + ft.typ, "message": ft.typ})
		return
	}
	f.mu.Lock()
	status, out := f.apply(op, d, n, &in)
	f.mu.Unlock()
	if ft.drop {
		conn, _, err := w.(http.Hijacker).Hijack()
		if err == nil {
			conn.Close()
		}
		return
	}
	answer(w, status, out)
}

func answer(w http.ResponseWriter, status int, out any) {
	w.Header().Set("Content-Type", "application/x-amz-json-1.0")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(out)
}

func invalid(message string) (int, any) {
	return http.StatusBadRequest, map[string]string{"__type": "com.amazonaws.dynamodb.v20120810#ValidationException", "message": message}
}

func fits(item attributes) bool {
	size := 0
	for name, value := range item {
		raw, err := base64.StdEncoding.DecodeString(value["B"])
		if err != nil {
			return false
		}
		size += len(name) + len(value["S"]) + len(raw)
	}
	return size <= 400<<10
}

func (f *fake) apply(op, d, n string, in *request) (int, any) {
	key := [2]string{d, n}
	old, ok := f.items[key]
	switch {
	case (op == "GetItem" || op == "Query") && !in.ConsistentRead:
		return invalid("the fake reads only consistently")
	case op != "Query" && (len(d) == 0 || len(d) > 2048 || len(n) == 0 || len(n) > 1024):
		return invalid("a key attribute is empty, or longer than DynamoDB allows")
	case op == "PutItem" && !fits(in.Item):
		return invalid("Item size has exceeded the maximum allowed size")
	case op == "GetItem" && ok:
		return http.StatusOK, map[string]any{"Item": old}
	case op == "GetItem":
		return http.StatusOK, map[string]any{}
	case op == "PutItem":
		var holds bool
		switch in.ConditionExpression {
		case "attribute_not_exists(d)":
			holds = !ok
		case "t = :t":
			holds = ok && old["t"]["S"] == in.ExpressionAttributeValues[":t"]["S"]
		default:
			return http.StatusBadRequest, map[string]string{"__type": "com.amazonaws.dynamodb.v20120810#ValidationException", "message": in.ConditionExpression}
		}
		if !holds {
			return http.StatusBadRequest, map[string]string{"__type": "com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException", "message": "The conditional request failed"}
		}
		f.items[key] = in.Item
		return http.StatusOK, allOld(in, old)
	case op == "DeleteItem":
		delete(f.items, key)
		return http.StatusOK, allOld(in, old)
	case op == "Query" && in.KeyConditionExpression == "d = :d" && in.ProjectionExpression == "n":
		var names []string
		for k := range f.items {
			if k[0] == d && k[1] > in.ExclusiveStartKey["n"]["S"] {
				names = append(names, k[1])
			}
		}
		slices.Sort(names)
		out := map[string]any{}
		if len(names) >= f.page {
			names = names[:f.page]
			out["LastEvaluatedKey"] = attributes{"d": {"S": d}, "n": {"S": names[len(names)-1]}}
		}
		items := []attributes{}
		for _, name := range names {
			items = append(items, attributes{"n": {"S": name}})
		}
		out["Items"], out["Count"], out["ScannedCount"] = items, len(items), len(items)
		return http.StatusOK, out
	default:
		return http.StatusBadRequest, map[string]string{"__type": "com.amazonaws.dynamodb.v20120810#ValidationException", "message": op}
	}
}

func allOld(in *request, old attributes) map[string]any {
	if in.ReturnValues != "ALL_OLD" || old == nil {
		return map[string]any{}
	}
	return map[string]any{"Attributes": old}
}

func open(t *testing.T) (*Journal, *fake, *mem.Journal) {
	t.Helper()
	f := &fake{items: map[[2]string]attributes{}, calls: map[string]int{}, page: 2}
	bucket := mem.New()
	j := f.journal(t, bucket)
	return j, f, bucket
}

func (f *fake) journal(t *testing.T, bucket *mem.Journal) *Journal {
	t.Helper()
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	for _, kv := range os.Environ() {
		if k, _, _ := strings.Cut(kv, "="); strings.HasPrefix(k, "AWS_") {
			t.Setenv(k, "")
		}
	}
	none := filepath.Join(t.TempDir(), "none")
	t.Setenv("AWS_CONFIG_FILE", none)
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", none)
	t.Setenv("AWS_ACCESS_KEY_ID", "kitva")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "kitva")
	t.Setenv("AWS_REGION", "eu-north-1")
	j, err := New(t.Context(), "kitva", "", "", "", bucket)
	if err != nil {
		t.Fatal(err)
	}
	atFake := func(c *awsdynamodb.Client) *awsdynamodb.Client {
		return awsdynamodb.New(c.Options(), func(o *awsdynamodb.Options) {
			o.BaseEndpoint = aws.String(srv.URL)
			o.Retryer = retry.AddWithMaxBackoffDelay(o.Retryer, time.Millisecond)
		})
	}
	j.client, j.trims = atFake(j.client), atFake(j.trims)
	return j
}

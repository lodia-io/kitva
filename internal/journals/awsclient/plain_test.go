package awsclient

import (
	"io"
	"net/http"
	"strings"
	"testing"

	smithyhttp "github.com/aws/smithy-go/transport/http"
)

func build(t *testing.T, body io.Reader) *http.Request {
	t.Helper()
	in, err := smithyhttp.NewStackRequest().(*smithyhttp.Request).SetStream(body)
	if err != nil {
		t.Fatal(err)
	}
	return in.Build(t.Context())
}

func TestABodyDrainedAfterItsCloseIsNoError(t *testing.T) {
	r := build(t, strings.NewReader("body"))
	_, err := Plain{Next: smithyhttp.ClientDoFunc(func(sent *http.Request) (*http.Response, error) {
		if data, err := io.ReadAll(sent.Body); err != nil || string(data) != "body" {
			t.Errorf("the body sent reads %q, %v", data, err)
		}
		r.Body.Close()
		_, err := io.Copy(io.Discard, sent.Body)
		return nil, err
	})}.Do(r)
	if err != nil {
		t.Errorf("draining the closed body: %v", err)
	}
}

func TestARequestWithNoBodyIsSentWithNone(t *testing.T) {
	_, _ = Plain{Next: smithyhttp.ClientDoFunc(func(sent *http.Request) (*http.Response, error) {
		if sent.Body != nil {
			t.Errorf("a request with no body is sent with %T", sent.Body)
		}
		return nil, nil
	})}.Do(build(t, nil))
}

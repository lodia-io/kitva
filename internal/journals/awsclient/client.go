package awsclient

import (
	"context"
	"errors"
	"io"
	"net/http"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
)

// New returns the client a journal's calls go through, on the transport of sdk, the client the SDK resolved for the
// service from a config of Load: its proxies, its CA bundle, its times to connect and HTTP/1.1 stay. It closes its
// idle connections when a call runs out of time, so the try after it goes out on a new connection. It follows no
// redirect.
func New(sdk aws.HTTPClient) Plain {
	return Plain{Next: client{&http.Client{
		Transport:     sdk.(*awshttp.BuildableClient).GetTransport(),
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}}
}

type client struct{ *http.Client }

func (c client) Do(r *http.Request) (*http.Response, error) {
	failed := func() {
		if errors.Is(r.Context().Err(), context.DeadlineExceeded) {
			c.CloseIdleConnections()
		}
	}
	resp, err := c.Client.Do(r)
	if err != nil {
		failed()
		return nil, err
	}
	resp.Body = body{resp.Body, failed}
	return resp, nil
}

type body struct {
	io.ReadCloser
	failed func()
}

func (b body) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err != nil {
		b.failed()
	}
	return n, err
}

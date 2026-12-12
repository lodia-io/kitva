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
// service: its proxies, its CA bundle and its times to connect stay. It speaks HTTP/1.1 alone and closes its idle
// connections when a call runs out of time, so the try after it goes out on a new connection. It follows no redirect.
func New(sdk aws.HTTPClient) Plain {
	transport := sdk.(*awshttp.BuildableClient).GetTransport()
	transport.Protocols = new(http.Protocols)
	transport.Protocols.SetHTTP1(true)
	// GetTransport answers a clone, and cloning a transport that may speak HTTP/2 has put h2 in its TLS offer.
	transport.TLSClientConfig.NextProtos = nil
	return Plain{Next: client{&http.Client{
		Transport:     transport,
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

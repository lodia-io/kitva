// Package awsclient holds what the S3 and DynamoDB journals share of their AWS SDK clients.
package awsclient

import (
	"io"
	"net/http"

	"github.com/aws/aws-sdk-go-v2/aws"
)

// Plain sends a request with a body that has only Read and Close.
//
// @todo delete the package and its uses once the body smithy-go hands net/http answers WriteTo after Close with no
// error (https://github.com/aws/smithy-go/issues/719 and /751): net/http takes the io.EOF it answers for a failed
// write and closes the connection under an answer still being read.
type Plain struct{ Next aws.HTTPClient }

func (p Plain) Do(r *http.Request) (*http.Response, error) {
	if r.Body != nil {
		r.Body = struct{ io.ReadCloser }{r.Body}
	}
	return p.Next.Do(r)
}

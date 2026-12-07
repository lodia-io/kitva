package bucket

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

type S3 struct {
	client *s3.Client
	bucket string
}

// NewS3 reads credentials and the region as the AWS SDK does; endpoint, when set, names an S3-compatible store.
func NewS3(ctx context.Context, endpoint, bucket string) (*S3, error) {
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return nil, err
	}
	client := s3.NewFromConfig(cfg, func(o *s3.Options) {
		if endpoint != "" {
			o.BaseEndpoint = aws.String(endpoint)
			o.UsePathStyle = true
		}
		o.RetryMaxAttempts = 1
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
	})
	return &S3{client: client, bucket: bucket}, nil
}

func translate(err error) error {
	if re, ok := errors.AsType[*smithyhttp.ResponseError](err); ok {
		switch re.HTTPStatusCode() {
		case http.StatusPreconditionFailed:
			return ErrPrecondition
		case http.StatusNotFound:
			return ErrNotFound
		}
	}
	if api, ok := errors.AsType[smithy.APIError](err); ok {
		switch api.ErrorCode() {
		case "PreconditionFailed":
			return ErrPrecondition
		case "NoSuchKey":
			return ErrNotFound
		}
	}
	return err
}

// Status names how a request failed: its HTTP status, or what kept it from having one.
func Status(err error) string {
	switch {
	case errors.Is(err, ErrPrecondition):
		return "412"
	case errors.Is(err, ErrNotFound):
		return "404"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	}
	var re *smithyhttp.ResponseError
	if errors.As(err, &re) && re.HTTPStatusCode() != 0 {
		return strconv.Itoa(re.HTTPStatusCode())
	}
	return "transport"
}

func (b *S3) Get(ctx context.Context, key string) ([]byte, string, error) {
	out, err := b.client.GetObject(ctx, &s3.GetObjectInput{Bucket: &b.bucket, Key: &key})
	if err != nil {
		return nil, "", translate(err)
	}
	defer out.Body.Close()
	data, err := io.ReadAll(out.Body)
	return data, aws.ToString(out.ETag), err
}

func (b *S3) put(ctx context.Context, in *s3.PutObjectInput, data []byte) (string, error) {
	in.Bucket, in.Body = &b.bucket, bytes.NewReader(data)
	out, err := b.client.PutObject(ctx, in)
	if err != nil {
		return "", translate(err)
	}
	return aws.ToString(out.ETag), nil
}

func (b *S3) PutIfAbsent(ctx context.Context, key string, data []byte) (string, error) {
	return b.put(ctx, &s3.PutObjectInput{Key: &key, IfNoneMatch: aws.String("*")}, data)
}

func (b *S3) PutIfMatch(ctx context.Context, key string, data []byte, tag string) (string, error) {
	return b.put(ctx, &s3.PutObjectInput{Key: &key, IfMatch: &tag}, data)
}

func (b *S3) List(ctx context.Context, prefix, after string) ([]string, error) {
	var keys []string
	in := &s3.ListObjectsV2Input{Bucket: &b.bucket, Prefix: &prefix}
	// A directory bucket (S3 Express One Zone) takes no StartAfter and lists its keys in no order.
	directory := strings.HasSuffix(b.bucket, "--x-s3")
	if after != "" && !directory {
		in.StartAfter = &after
	}
	pages := s3.NewListObjectsV2Paginator(b.client, in)
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, translate(err)
		}
		for _, o := range page.Contents {
			if k := aws.ToString(o.Key); k > after {
				keys = append(keys, k)
			}
		}
	}
	if directory {
		slices.Sort(keys)
	}
	return keys, nil
}

func (b *S3) Delete(ctx context.Context, keys ...string) error {
	for len(keys) > 0 {
		n := min(len(keys), 1000)
		ids := make([]types.ObjectIdentifier, n)
		for i, key := range keys[:n] {
			ids[i] = types.ObjectIdentifier{Key: aws.String(key)}
		}
		if _, err := b.client.DeleteObjects(ctx, &s3.DeleteObjectsInput{Bucket: &b.bucket, Delete: &types.Delete{Objects: ids, Quiet: aws.Bool(true)}}); err != nil {
			return translate(err)
		}
		keys = keys[n:]
	}
	return nil
}

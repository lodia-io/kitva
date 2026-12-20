// Package s3 is a journal on S3, S3 Express One Zone or any S3-compatible store with conditional writes: an
// object under its key, and a log's entry as the object <log>log/<index, 20 digits>.
package s3

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	"go.kitva.io/kitva/internal/journals/awsclient"
	"go.kitva.io/kitva/journal"
)

// Journal needs s3:ListBucket on its prefix besides the reads and writes: without it S3 answers a missing key with
// 403, which is not known, and a read of the log's next index would never find the end.
type Journal struct {
	client *awss3.Client
	bucket string
}

// New reads credentials and the region as the AWS SDK does, unless profile or region is set; endpoint, when set, names an
// S3-compatible store, which is reached by path style.
func New(ctx context.Context, endpoint, region, profile, bucket string) (*Journal, error) {
	cfg, err := awsclient.Load(ctx, region, profile)
	if err != nil {
		return nil, err
	}
	client := awss3.NewFromConfig(cfg, func(o *awss3.Options) {
		if endpoint != "" {
			o.BaseEndpoint = aws.String(endpoint)
			o.UsePathStyle = true
		}
		o.HTTPClient = awsclient.New(o.HTTPClient)
		o.RetryMaxAttempts = 1
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
		o.APIOptions = append(o.APIOptions, func(stack *middleware.Stack) error {
			return stack.Initialize.Add(middleware.InitializeMiddlewareFunc("SessionTimeout", sessionTimeout), middleware.Before)
		})
	})
	client = awss3.New(client.Options(), func(o *awss3.Options) { o.ExpressCredentials = sessions{o.ExpressCredentials} })
	return &Journal{client: client, bucket: bucket}, nil
}

// sessions hides the type of the SDK's own provider of S3 Express's sessions, which the SDK would copy for each call:
// each call in a session's last minute would then ask for the next one beside the others.
type sessions struct {
	awss3.ExpressCredentialsProvider
}

// sessionTimeout gives the request for a session 5 s of its own: the SDK sends it under the context of the call that
// found the session ending, and goes on without its answer, so the call's end would cut it.
func sessionTimeout(ctx context.Context, in middleware.InitializeInput, next middleware.InitializeHandler) (middleware.InitializeOutput, middleware.Metadata, error) {
	if _, ok := in.Parameters.(*awss3.CreateSessionInput); ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
	}
	return next.HandleInitialize(ctx, in)
}

func entry(log string, index uint64) string { return fmt.Sprintf("%slog/%020d", log, index) }

func status(err error) int {
	if re, ok := errors.AsType[*smithyhttp.ResponseError](err); ok {
		return re.HTTPStatusCode()
	}
	return 0
}

func refused(err error) bool { return status(err) == http.StatusPreconditionFailed }

func noSuchKey(err error) bool {
	api, ok := errors.AsType[smithy.APIError](err)
	return ok && status(err) == http.StatusNotFound && api.ErrorCode() == "NoSuchKey"
}

// Get takes a 404 that names the key as not found; every other error is not known, and so is an answer without an
// ETag, which S3 never gives.
func (b *Journal) Get(ctx context.Context, key string) ([]byte, string, error) {
	out, err := b.client.GetObject(ctx, &awss3.GetObjectInput{Bucket: &b.bucket, Key: &key})
	if noSuchKey(err) {
		return nil, "", journal.ErrNotFound
	}
	if err != nil {
		return nil, "", err
	}
	defer out.Body.Close()
	tag := aws.ToString(out.ETag)
	if tag == "" {
		return nil, "", fmt.Errorf("s3: a get of %s answered without an ETag", key)
	}
	data, err := io.ReadAll(out.Body)
	return data, tag, err
}

// put takes a 412 as a refusal; every other error is not known, and so is an answer without an ETag, which S3 never
// gives.
func (b *Journal) put(ctx context.Context, in *awss3.PutObjectInput, data []byte) (string, error) {
	in.Bucket, in.Body = &b.bucket, bytes.NewReader(data)
	out, err := b.client.PutObject(ctx, in)
	if refused(err) {
		return "", journal.ErrRefused
	}
	if err != nil {
		return "", err
	}
	if aws.ToString(out.ETag) == "" {
		return "", fmt.Errorf("s3: a write of %s answered without an ETag", aws.ToString(in.Key))
	}
	return aws.ToString(out.ETag), nil
}

func (b *Journal) Create(ctx context.Context, key string, data []byte) (string, error) {
	return b.put(ctx, &awss3.PutObjectInput{Key: &key, IfNoneMatch: aws.String("*")}, data)
}

// Replace takes a 404 that names the key as a refusal: S3 answers a replace of a missing key so.
func (b *Journal) Replace(ctx context.Context, key string, data []byte, tag string) (string, error) {
	newTag, err := b.put(ctx, &awss3.PutObjectInput{Key: &key, IfMatch: &tag}, data)
	if noSuchKey(err) {
		return "", journal.ErrRefused
	}
	return newTag, err
}

// List lists every level under dir, in the order S3 gives, which a directory bucket does not keep.
func (b *Journal) List(ctx context.Context, dir string) ([]string, error) {
	var keys []string
	pages := awss3.NewListObjectsV2Paginator(b.client, &awss3.ListObjectsV2Input{Bucket: &b.bucket, Prefix: &dir})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		// The paginator takes such a page for the last one.
		if aws.ToBool(page.IsTruncated) && aws.ToString(page.NextContinuationToken) == "" {
			return nil, fmt.Errorf("s3: a page listing %s says it is truncated and gives no continuation token", dir)
		}
		for _, o := range page.Contents {
			keys = append(keys, aws.ToString(o.Key))
		}
	}
	return keys, nil
}

// Delete sends every batch whatever the others answered, and returns each key S3 did not delete and each batch
// whose answer is not known. S3 answers a missing key as deleted.
func (b *Journal) Delete(ctx context.Context, keys ...string) error {
	var errs []error
	for batch := range slices.Chunk(keys, 1000) {
		ids := make([]types.ObjectIdentifier, len(batch))
		for i, key := range batch {
			ids[i] = types.ObjectIdentifier{Key: aws.String(key)}
		}
		out, err := b.client.DeleteObjects(ctx, &awss3.DeleteObjectsInput{Bucket: &b.bucket, Delete: &types.Delete{Objects: ids, Quiet: aws.Bool(true)}})
		if err != nil {
			errs = append(errs, fmt.Errorf("s3: a delete of %s: %w", strings.Join(batch, " "), err))
			continue
		}
		for _, e := range out.Errors {
			errs = append(errs, fmt.Errorf("s3: a delete of %s: %s: %s", aws.ToString(e.Key), aws.ToString(e.Code), aws.ToString(e.Message)))
		}
	}
	return errors.Join(errs...)
}

func (b *Journal) Append(ctx context.Context, log string, index uint64, data []byte) error {
	_, err := b.Create(ctx, entry(log, index), data)
	return err
}

func (b *Journal) Read(ctx context.Context, log string, index uint64) ([]byte, error) {
	data, _, err := b.Get(ctx, entry(log, index))
	return data, err
}

func (b *Journal) Trim(ctx context.Context, log string, indexes ...uint64) error {
	keys := make([]string, len(indexes))
	for i, index := range indexes {
		keys[i] = entry(log, index)
	}
	return b.Delete(ctx, keys...)
}

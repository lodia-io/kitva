// Package dynamodb is a journal on a DynamoDB table, with what an item cannot hold in an S3 bucket.
package dynamodb

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/ratelimit"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/config"
	awsdynamodb "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"golang.org/x/sync/errgroup"

	"go.kitva.io/kitva/internal/journals/s3"
	"go.kitva.io/kitva/journal"
)

// itemMax leaves room under DynamoDB's 400 KB item for the key, the tag and the attribute names.
const itemMax = 350 << 10

// Journal keeps each object as an item of a DynamoDB table, keyed by its directory and its name, and an object
// too large for an item in an S3 bucket, under a name of its own the item points to. A log's entry is the object
// <log>log/<index, 20 digits>.
type Journal struct {
	client *awsdynamodb.Client
	table  string
	large  *s3.Journal
}

// New reads credentials and the region as the AWS SDK does.
func New(ctx context.Context, table string, large *s3.Journal) (*Journal, error) {
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return nil, err
	}
	// A throttled request is refused whole, so the client retries it even for a conditional write, and a Query
	// goes on from the page refused instead of from its first.
	client := awsdynamodb.NewFromConfig(cfg, func(o *awsdynamodb.Options) {
		o.Retryer = retry.NewStandard(func(s *retry.StandardOptions) {
			s.MaxAttempts = 10
			s.MaxBackoff = time.Second
			s.Retryables = []retry.IsErrorRetryable{retry.RetryableErrorCode{Codes: retry.DefaultThrottleErrorCodes}}
			s.RateLimiter = ratelimit.None
		})
	})
	return &Journal{client: client, table: table, large: large}, nil
}

// itemKey names a key's item; the leading slash keeps the partition key of a key with no directory non-empty.
func itemKey(key string) map[string]types.AttributeValue {
	i := strings.LastIndexByte(key, '/') + 1
	return map[string]types.AttributeValue{
		"d": &types.AttributeValueMemberS{Value: "/" + key[:i]},
		"n": &types.AttributeValueMemberS{Value: key[i:]},
	}
}

func entry(log string, index uint64) string { return fmt.Sprintf("%slog/%020d", log, index) }

func str(item map[string]types.AttributeValue, name string) string {
	if v, ok := item[name].(*types.AttributeValueMemberS); ok {
		return v.Value
	}
	return ""
}

func (b *Journal) Get(ctx context.Context, key string) ([]byte, string, error) {
	out, err := b.client.GetItem(ctx, &awsdynamodb.GetItemInput{TableName: &b.table, Key: itemKey(key), ConsistentRead: aws.Bool(true)})
	if err != nil {
		return nil, "", err
	}
	if out.Item == nil {
		return nil, "", journal.ErrNotFound
	}
	tag := str(out.Item, "t")
	if large := str(out.Item, "s3"); large != "" {
		data, _, err := b.large.Get(ctx, large)
		return data, tag, err
	}
	data, _ := out.Item["v"].(*types.AttributeValueMemberB)
	if data == nil {
		return nil, "", fmt.Errorf("dynamodb: item %q has no value", key)
	}
	return data.Value, tag, nil
}

func (b *Journal) put(ctx context.Context, key string, data []byte, cond string, values map[string]types.AttributeValue) (string, error) {
	raw := make([]byte, 8)
	if _, err := rand.Read(raw); err != nil {
		return "", err
	}
	tag := hex.EncodeToString(raw)
	item := itemKey(key)
	item["t"] = &types.AttributeValueMemberS{Value: tag}
	var large string
	if len(data) > itemMax {
		large = "large/" + key + "/" + tag
		_, err := b.large.Create(ctx, large, data)
		if errors.Is(err, journal.ErrRefused) {
			return "", fmt.Errorf("dynamodb: the bucket refused %s, the body of %s: %v", large, key, err) //nolint:errorlint // not ErrRefused: the table never evaluated the item's condition
		}
		if err != nil {
			return "", err
		}
		item["s3"] = &types.AttributeValueMemberS{Value: large}
	} else {
		item["v"] = &types.AttributeValueMemberB{Value: data}
	}
	out, err := b.client.PutItem(ctx, &awsdynamodb.PutItemInput{TableName: &b.table, Item: item, ConditionExpression: &cond,
		ExpressionAttributeValues: values, ReturnValues: types.ReturnValueAllOld})
	if _, ok := errors.AsType[*types.ConditionalCheckFailedException](err); ok {
		if large != "" {
			_ = b.large.Delete(context.WithoutCancel(ctx), large)
		}
		return "", journal.ErrRefused
	}
	if err != nil {
		return "", err
	}
	if old := str(out.Attributes, "s3"); old != "" {
		_ = b.large.Delete(context.WithoutCancel(ctx), old)
	}
	return tag, nil
}

func (b *Journal) Create(ctx context.Context, key string, data []byte) (string, error) {
	return b.put(ctx, key, data, "attribute_not_exists(d)", nil)
}

func (b *Journal) Replace(ctx context.Context, key string, data []byte, tag string) (string, error) {
	return b.put(ctx, key, data, "t = :t", map[string]types.AttributeValue{":t": &types.AttributeValueMemberS{Value: tag}})
}

// List reads one directory: every caller lists the objects of one kind, which share it.
func (b *Journal) List(ctx context.Context, dir string) ([]string, error) {
	if dir != "" && !strings.HasSuffix(dir, "/") {
		return nil, fmt.Errorf("dynamodb: a table lists a directory, and %q is none", dir)
	}
	var keys []string
	pages := awsdynamodb.NewQueryPaginator(b.client, &awsdynamodb.QueryInput{TableName: &b.table, ConsistentRead: aws.Bool(true),
		ProjectionExpression: aws.String("n"), KeyConditionExpression: aws.String("d = :d"),
		ExpressionAttributeValues: map[string]types.AttributeValue{":d": &types.AttributeValueMemberS{Value: "/" + dir}}})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		for _, item := range page.Items {
			keys = append(keys, dir+str(item, "n"))
		}
	}
	return keys, nil
}

func (b *Journal) Delete(ctx context.Context, keys ...string) error {
	var (
		mu    sync.Mutex
		large []string
		g     errgroup.Group
	)
	g.SetLimit(16)
	for _, key := range keys {
		g.Go(func() error {
			out, err := b.client.DeleteItem(ctx, &awsdynamodb.DeleteItemInput{TableName: &b.table, Key: itemKey(key), ReturnValues: types.ReturnValueAllOld})
			if err != nil {
				return err
			}
			if old := str(out.Attributes, "s3"); old != "" {
				mu.Lock()
				large = append(large, old)
				mu.Unlock()
			}
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return err
	}
	return b.large.Delete(ctx, large...)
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

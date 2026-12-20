// Package dynamodb is a journal on a DynamoDB table, with what an item cannot hold in a bucket.
package dynamodb

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/ratelimit"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	awsdynamodb "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"golang.org/x/sync/errgroup"

	"go.kitva.io/kitva/internal/journals/awsclient"
	"go.kitva.io/kitva/journal"
)

// itemMax leaves room under DynamoDB's 400 KB item for the key, the tag and the attribute names.
const itemMax = 350 << 10

// Journal keeps each object as an item of a DynamoDB table, keyed by its directory and its name, and each entry of
// a log as an item on a partition of its own; a value too large for an item it keeps in a bucket, under a name of
// its own the item points to.
type Journal struct {
	client *awsdynamodb.Client
	trims  *awsdynamodb.Client
	table  string
	large  journal.Journal
}

// New reads credentials and the region as the AWS SDK does, unless region is set; endpoint, when set, names a
// DynamoDB-compatible service. bucket holds what an item cannot, through its objects.
func New(ctx context.Context, table, endpoint, region, profile string, bucket journal.Journal) (*Journal, error) {
	if bucket == nil {
		return nil, errors.New("dynamodb: a table needs a bucket for what an item cannot hold")
	}
	cfg, err := awsclient.Load(ctx, region, profile)
	if err != nil {
		return nil, err
	}
	var base *string
	if endpoint != "" {
		base = aws.String(endpoint)
	}
	client := awsdynamodb.NewFromConfig(cfg, func(o *awsdynamodb.Options) {
		o.BaseEndpoint = base
		o.HTTPClient = awsclient.New(o.HTTPClient)
		o.Retryer = retry.NewStandard(retries)
	})
	// Trims yield to every other call: in the adaptive mode a client slows its own sending when the table throttles it.
	trims := awsdynamodb.NewFromConfig(cfg, func(o *awsdynamodb.Options) {
		o.BaseEndpoint = base
		o.HTTPClient = awsclient.New(o.HTTPClient)
		o.Retryer = retry.NewAdaptiveMode(func(a *retry.AdaptiveModeOptions) { a.StandardOptions = append(a.StandardOptions, retries) })
	})
	return &Journal{client: client, trims: trims, table: table, large: bucket}, nil
}

// retries sends a throttled request again: a throttled request is refused whole, so even a conditional write is
// sent again, and a Query goes on from the page refused instead of from its first.
func retries(s *retry.StandardOptions) {
	s.MaxAttempts = 10
	s.MaxBackoff = time.Second
	s.Retryables = []retry.IsErrorRetryable{retry.RetryableErrorCode{Codes: retry.DefaultThrottleErrorCodes}}
	s.RateLimiter = ratelimit.None
}

// objectKey names a key's item; the leading slash keeps the partition key of a key with no directory non-empty.
func objectKey(key string) map[string]types.AttributeValue {
	i := strings.LastIndexByte(key, '/') + 1
	return map[string]types.AttributeValue{
		"d": &types.AttributeValueMemberS{Value: "/" + key[:i]},
		"n": &types.AttributeValueMemberS{Value: key[i:]},
	}
}

// entryKey names an entry's item: its partition key ends in the index, where every object's ends in a slash, and its
// sort key is "-", since a key attribute may not be empty.
func entryKey(name string) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{
		"d": &types.AttributeValueMemberS{Value: "/" + name},
		"n": &types.AttributeValueMemberS{Value: "-"},
	}
}

func entry(log string, index uint64) string { return fmt.Sprintf("%slog/%020d", log, index) }

func str(item map[string]types.AttributeValue, name string) string {
	if v, ok := item[name].(*types.AttributeValueMemberS); ok {
		return v.Value
	}
	return ""
}

// get reads an item and the body it names. A body the bucket does not hold sends it back to the item: the item gone
// is not found, another body a write that replaced it, and the same body one lost, which is not known.
func (b *Journal) get(ctx context.Context, name string, key map[string]types.AttributeValue) ([]byte, string, error) {
	var lost string
	for {
		out, err := b.client.GetItem(ctx, &awsdynamodb.GetItemInput{TableName: &b.table, Key: key, ConsistentRead: aws.Bool(true)})
		if err != nil {
			return nil, "", err
		}
		if out.Item == nil {
			return nil, "", journal.ErrNotFound
		}
		tag, body := str(out.Item, "t"), str(out.Item, "s3")
		if body == "" {
			data, _ := out.Item["v"].(*types.AttributeValueMemberB)
			if data == nil {
				return nil, "", fmt.Errorf("dynamodb: item %q has no value", name)
			}
			return data.Value, tag, nil
		}
		if body == lost {
			return nil, "", fmt.Errorf("dynamodb: %s names %s, which the bucket does not hold", name, body)
		}
		data, _, err := b.large.Get(ctx, body)
		if !errors.Is(err, journal.ErrNotFound) {
			return data, tag, err
		}
		lost = body
	}
}

func (b *Journal) put(ctx context.Context, name string, item map[string]types.AttributeValue, data []byte, cond string, values map[string]types.AttributeValue) (string, error) {
	raw := make([]byte, 8)
	if _, err := rand.Read(raw); err != nil {
		return "", err
	}
	tag := hex.EncodeToString(raw)
	item["t"] = &types.AttributeValueMemberS{Value: tag}
	var large string
	if len(data) > itemMax {
		large = "large/" + name + "/" + tag
		_, err := b.large.Create(ctx, large, data)
		if errors.Is(err, journal.ErrRefused) {
			return "", fmt.Errorf("dynamodb: the bucket refused %s, the body of %s: %v", large, name, err) //nolint:errorlint // not ErrRefused: the table never evaluated the item's condition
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
			_ = b.removeBody(ctx, large)
		}
		return "", journal.ErrRefused
	}
	if err != nil {
		return "", err
	}
	if old := str(out.Attributes, "s3"); old != "" {
		_ = b.removeBody(ctx, old)
	}
	return tag, nil
}

// remove deletes the items of names, each before the body it named, so that a delete is one step, and goes past
// every failure to return them all.
func (b *Journal) remove(ctx context.Context, client *awsdynamodb.Client, inFlight int, names []string, key func(string) map[string]types.AttributeValue) error {
	errs := make([]error, len(names))
	var g errgroup.Group
	g.SetLimit(inFlight)
	for i, name := range names {
		g.Go(func() error {
			errs[i] = b.removeOne(ctx, client, name, key(name))
			return nil
		})
	}
	_ = g.Wait()
	return errors.Join(errs...)
}

func (b *Journal) removeOne(ctx context.Context, client *awsdynamodb.Client, name string, key map[string]types.AttributeValue) error {
	out, err := client.DeleteItem(ctx, &awsdynamodb.DeleteItemInput{TableName: &b.table, Key: key, ReturnValues: types.ReturnValueAllOld})
	if err != nil {
		return fmt.Errorf("dynamodb: delete %s: %w", name, err)
	}
	body := str(out.Attributes, "s3")
	if body == "" {
		return nil
	}
	for try := range 3 {
		time.Sleep(time.Duration(try) * 100 * time.Millisecond)
		if err = b.removeBody(ctx, body); err == nil {
			return nil
		}
	}
	return fmt.Errorf("dynamodb: %s is deleted, and its body %s is left in the bucket: %w", name, body, err)
}

// removeBody deletes a body that no item names, even when its call is cancelled: nothing would find it later.
func (b *Journal) removeBody(ctx context.Context, body string) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	return b.large.Delete(ctx, body)
}

func (b *Journal) Get(ctx context.Context, key string) ([]byte, string, error) {
	return b.get(ctx, key, objectKey(key))
}

func (b *Journal) Create(ctx context.Context, key string, data []byte) (string, error) {
	return b.put(ctx, key, objectKey(key), data, "attribute_not_exists(d)", nil)
}

func (b *Journal) Replace(ctx context.Context, key string, data []byte, tag string) (string, error) {
	return b.put(ctx, key, objectKey(key), data, "t = :t", map[string]types.AttributeValue{":t": &types.AttributeValueMemberS{Value: tag}})
}

// List reads one directory: every caller lists the objects of one kind, which share it. No entry's partition key
// is a directory, so no entry is listed.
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
	return b.remove(ctx, b.client, 16, keys, objectKey)
}

func (b *Journal) Append(ctx context.Context, log string, index uint64, data []byte) error {
	name := entry(log, index)
	_, err := b.put(ctx, name, entryKey(name), data, "attribute_not_exists(d)", nil)
	return err
}

func (b *Journal) Read(ctx context.Context, log string, index uint64) ([]byte, error) {
	name := entry(log, index)
	data, _, err := b.get(ctx, name, entryKey(name))
	return data, err
}

func (b *Journal) Trim(ctx context.Context, log string, indexes ...uint64) error {
	names := make([]string, len(indexes))
	for i, index := range indexes {
		names[i] = entry(log, index)
	}
	return b.remove(ctx, b.trims, 4, names, entryKey)
}

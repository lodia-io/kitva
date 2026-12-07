package bucket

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
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"golang.org/x/sync/errgroup"
)

// itemMax leaves room under DynamoDB's 400 KB item for the key, the tag and the attribute names.
const itemMax = 350 << 10

// Dynamo keeps each object as an item of a DynamoDB table, keyed by its directory and its name, and an object
// too large for an item in an S3 bucket, under a name of its own the item points to.
type Dynamo struct {
	client *dynamodb.Client
	table  string
	large  *S3
}

// NewDynamo reads credentials and the region as the AWS SDK does.
func NewDynamo(ctx context.Context, table string, large *S3) (*Dynamo, error) {
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return nil, err
	}
	// A throttled request is refused whole, so the client retries it even for a conditional write, and a Query
	// goes on from the page refused instead of from its first.
	client := dynamodb.NewFromConfig(cfg, func(o *dynamodb.Options) {
		o.Retryer = retry.NewStandard(func(s *retry.StandardOptions) {
			s.MaxAttempts = 10
			s.MaxBackoff = time.Second
			s.Retryables = []retry.IsErrorRetryable{retry.RetryableErrorCode{Codes: retry.DefaultThrottleErrorCodes}}
			s.RateLimiter = ratelimit.None
		})
	})
	return &Dynamo{client: client, table: table, large: large}, nil
}

// itemKey names a key's item; the leading slash keeps the partition key of a key with no directory non-empty.
func itemKey(key string) map[string]types.AttributeValue {
	i := strings.LastIndexByte(key, '/') + 1
	return map[string]types.AttributeValue{
		"d": &types.AttributeValueMemberS{Value: "/" + key[:i]},
		"n": &types.AttributeValueMemberS{Value: key[i:]},
	}
}

func str(item map[string]types.AttributeValue, name string) string {
	if v, ok := item[name].(*types.AttributeValueMemberS); ok {
		return v.Value
	}
	return ""
}

func (b *Dynamo) Get(ctx context.Context, key string) ([]byte, string, error) {
	out, err := b.client.GetItem(ctx, &dynamodb.GetItemInput{TableName: &b.table, Key: itemKey(key), ConsistentRead: aws.Bool(true)})
	if err != nil {
		return nil, "", err
	}
	if out.Item == nil {
		return nil, "", ErrNotFound
	}
	tag := str(out.Item, "t")
	if large := str(out.Item, "s3"); large != "" {
		data, _, err := b.large.Get(ctx, large)
		return data, tag, err
	}
	data, _ := out.Item["v"].(*types.AttributeValueMemberB)
	if data == nil {
		return nil, "", fmt.Errorf("bucket: item %q has no value", key)
	}
	return data.Value, tag, nil
}

func (b *Dynamo) put(ctx context.Context, key string, data []byte, cond string, values map[string]types.AttributeValue) (string, error) {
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
		if _, err := b.large.put(ctx, &s3.PutObjectInput{Key: &large}, data); err != nil {
			return "", err
		}
		item["s3"] = &types.AttributeValueMemberS{Value: large}
	} else {
		item["v"] = &types.AttributeValueMemberB{Value: data}
	}
	out, err := b.client.PutItem(ctx, &dynamodb.PutItemInput{TableName: &b.table, Item: item, ConditionExpression: &cond,
		ExpressionAttributeValues: values, ReturnValues: types.ReturnValueAllOld})
	var failed *types.ConditionalCheckFailedException
	if errors.As(err, &failed) {
		if large != "" {
			_ = b.large.Delete(context.WithoutCancel(ctx), large)
		}
		return "", ErrPrecondition
	}
	if err != nil {
		return "", err
	}
	if old := str(out.Attributes, "s3"); old != "" {
		_ = b.large.Delete(context.WithoutCancel(ctx), old)
	}
	return tag, nil
}

func (b *Dynamo) PutIfAbsent(ctx context.Context, key string, data []byte) (string, error) {
	return b.put(ctx, key, data, "attribute_not_exists(d)", nil)
}

func (b *Dynamo) PutIfMatch(ctx context.Context, key string, data []byte, tag string) (string, error) {
	return b.put(ctx, key, data, "t = :t", map[string]types.AttributeValue{":t": &types.AttributeValueMemberS{Value: tag}})
}

// List reads one directory: every caller lists the objects of one kind, which share it.
func (b *Dynamo) List(ctx context.Context, prefix, after string) ([]string, error) {
	if prefix != "" && !strings.HasSuffix(prefix, "/") {
		return nil, fmt.Errorf("bucket: a table lists a directory, and %q is none", prefix)
	}
	in := &dynamodb.QueryInput{TableName: &b.table, ConsistentRead: aws.Bool(true), ProjectionExpression: aws.String("n"),
		KeyConditionExpression:    aws.String("d = :d"),
		ExpressionAttributeValues: map[string]types.AttributeValue{":d": &types.AttributeValueMemberS{Value: "/" + prefix}}}
	if strings.HasPrefix(after, prefix) && after != prefix {
		in.KeyConditionExpression = aws.String("d = :d AND n > :a")
		in.ExpressionAttributeValues[":a"] = &types.AttributeValueMemberS{Value: after[len(prefix):]}
	}
	var keys []string
	pages := dynamodb.NewQueryPaginator(b.client, in)
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		for _, item := range page.Items {
			if k := prefix + str(item, "n"); k > after {
				keys = append(keys, k)
			}
		}
	}
	return keys, nil
}

func (b *Dynamo) Delete(ctx context.Context, keys ...string) error {
	var (
		mu    sync.Mutex
		large []string
		g     errgroup.Group
	)
	g.SetLimit(16)
	for _, key := range keys {
		g.Go(func() error {
			out, err := b.client.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: &b.table, Key: itemKey(key), ReturnValues: types.ReturnValueAllOld})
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

package awsclient

import (
	"context"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials/endpointcreds"
)

// credentialsTimeout bounds each request for credentials: the SDK refreshes them once for all callers and under no
// deadline of theirs, so one request that is never answered would stop every later call for good.
const credentialsTimeout = 5 * time.Second

func Load(ctx context.Context, region string) (aws.Config, error) {
	client := awshttp.NewBuildableClient().WithTimeout(credentialsTimeout)
	return config.LoadDefaultConfig(ctx, config.WithRegion(region), config.WithHTTPClient(client),
		// The sources of ECS and EKS Pod Identity take no client from the config.
		config.WithEndpointCredentialOptions(func(o *endpointcreds.Options) { o.HTTPClient = client }))
}

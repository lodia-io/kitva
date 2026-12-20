package awsclient

import (
	"context"
	"net/http"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials/endpointcreds"
)

// credentialsTimeout bounds each request for credentials: the SDK refreshes them once for all callers and under no
// deadline of theirs, so one request that is never answered would stop every later call for good.
const credentialsTimeout = 5 * time.Second

// idleConns is what a start reads at once: with the SDK's 10, a window would close the rest of its connections and open
// them again for the next.
const idleConns = 64

// Load reads the config as the AWS SDK does, with a client that speaks HTTP/1.1 alone, since the tries after one that
// ran out of time would stay on its connection over HTTP/2, and keeps idleConns idle connections to a host. A profile,
// when set, goes before the credentials in the environment, and the environment's region before the profile's.
func Load(ctx context.Context, region, profile string) (aws.Config, error) {
	client := awshttp.NewBuildableClient().WithTimeout(credentialsTimeout).WithTransportOptions(func(tr *http.Transport) {
		tr.Protocols = new(http.Protocols)
		tr.Protocols.SetHTTP1(true)
		tr.MaxIdleConnsPerHost = idleConns
		// The options get a clone, and cloning a transport that may speak HTTP/2 has put h2 in its TLS offer.
		tr.TLSClientConfig.NextProtos = nil
	})
	return config.LoadDefaultConfig(ctx, config.WithRegion(region), config.WithSharedConfigProfile(profile), config.WithHTTPClient(client),
		// The sources of ECS and EKS Pod Identity take no client from the config.
		config.WithEndpointCredentialOptions(func(o *endpointcreds.Options) { o.HTTPClient = client }))
}

package awsclient

import (
	"context"
	"encoding/pem"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
)

func muteAtFirst(t *testing.T, body func() string) (string, *atomic.Int32) {
	t.Helper()
	var asked atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if asked.Add(1) == 1 {
			select {
			case <-r.Context().Done():
			case <-t.Context().Done():
			}
			return
		}
		_, _ = io.WriteString(w, body())
	}))
	t.Cleanup(srv.Close)
	return srv.URL, &asked
}

func sts(operation string) string {
	return fmt.Sprintf(`<%[1]sResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><%[1]sResult><Credentials>`+
		`<AccessKeyId>key</AccessKeyId><SecretAccessKey>secret</SecretAccessKey><SessionToken>token</SessionToken><Expiration>%[2]s</Expiration>`+
		`</Credentials></%[1]sResult></%[1]sResponse>`, operation, time.Now().Add(time.Hour).UTC().Format(time.RFC3339))
}

func clearEnv(t *testing.T) {
	t.Helper()
	for _, kv := range os.Environ() {
		if k, _, _ := strings.Cut(kv, "="); strings.HasPrefix(k, "AWS_") {
			t.Setenv(k, "")
		}
	}
	t.Setenv("AWS_CONFIG_FILE", "/nonexistent")
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", "/nonexistent")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
}

func container() string {
	return fmt.Sprintf(`{"AccessKeyId":"key","SecretAccessKey":"secret","Token":"token","Expiration":%q}`, time.Now().Add(time.Hour).UTC().Format(time.RFC3339))
}

func TestARequestForCredentialsThatIsNeverAnsweredIsSentAgain(t *testing.T) {
	dir := t.TempDir()
	write := func(name, data string) string {
		file := filepath.Join(dir, name)
		if err := os.WriteFile(file, []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
		return file
	}
	const role = "arn:aws:iam::123456789012:role/kitva"
	webIdentity, webIdentityAsked := muteAtFirst(t, func() string { return sts("AssumeRoleWithWebIdentity") })
	podIdentity, podIdentityAsked := muteAtFirst(t, container)
	ecs, ecsAsked := muteAtFirst(t, container)
	assumes := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, sts("AssumeRole")) }))
	defer assumes.Close()

	sources := []struct {
		name  string
		env   map[string]string
		asked *atomic.Int32
		cfg   aws.Config
	}{
		{"web identity", map[string]string{
			"AWS_ROLE_ARN":                role,
			"AWS_WEB_IDENTITY_TOKEN_FILE": write("token", "jwt"),
			"AWS_ENDPOINT_URL_STS":        webIdentity,
		}, webIdentityAsked, aws.Config{}},
		{"EKS Pod Identity", map[string]string{
			"AWS_CONTAINER_CREDENTIALS_FULL_URI":     podIdentity + "/v1/credentials",
			"AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE": write("pod-token", "jwt"),
		}, podIdentityAsked, aws.Config{}},
		{"ECS", map[string]string{
			"AWS_CONTAINER_CREDENTIALS_FULL_URI": ecs + "/v2/credentials",
			"AWS_CONFIG_FILE":                    write("config", "[default]\nrole_arn = "+role+"\ncredential_source = EcsContainer\n"),
			"AWS_ENDPOINT_URL_STS":               assumes.URL,
		}, ecsAsked, aws.Config{}},
	}
	for i := range sources {
		clearEnv(t)
		for k, v := range sources[i].env {
			t.Setenv(k, v)
		}
		var err error
		if sources[i].cfg, err = Load(t.Context(), "eu-north-1", ""); err != nil {
			t.Fatal(err)
		}
	}
	var g sync.WaitGroup
	for _, s := range sources {
		g.Go(func() {
			ctx, cancel := context.WithTimeout(t.Context(), 3*credentialsTimeout)
			defer cancel()
			got, err := s.cfg.Credentials.Retrieve(ctx)
			if err != nil || got.AccessKeyID != "key" || s.asked.Load() != 2 {
				t.Errorf("%s: key %q after %d requests, %v", s.name, got.AccessKeyID, s.asked.Load(), err)
			}
		})
	}
	g.Wait()
}

func TestASourceOfCredentialsThatOffersHTTP2IsSpokenToInHTTP1(t *testing.T) {
	clearEnv(t)
	var protos []string
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		protos = append(protos, r.Proto)
		_, _ = io.WriteString(w, sts("AssumeRoleWithWebIdentity"))
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()
	dir := t.TempDir()
	for name, data := range map[string][]byte{"ca.pem": pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), "token": []byte("jwt")} {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("AWS_CA_BUNDLE", filepath.Join(dir, "ca.pem"))
	t.Setenv("AWS_ROLE_ARN", "arn:aws:iam::123456789012:role/kitva")
	t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", filepath.Join(dir, "token"))
	t.Setenv("AWS_ENDPOINT_URL_STS", srv.URL)
	cfg, err := Load(t.Context(), "eu-north-1", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cfg.Credentials.Retrieve(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(protos, []string{"HTTP/1.1"}) {
		t.Errorf("the source was spoken to in %v", protos)
	}
}

func TestAWindowOfReadsGoesOutAgainOnTheConnectionsOfTheLast(t *testing.T) {
	clearEnv(t)
	var opened atomic.Int32
	var arrived sync.WaitGroup
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		arrived.Done()
		arrived.Wait()
		_, _ = io.WriteString(w, "ok")
	}))
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			opened.Add(1)
		}
	}
	srv.Start()
	defer srv.Close()
	cfg, err := Load(t.Context(), "eu-north-1", "")
	if err != nil {
		t.Fatal(err)
	}
	client := New(cfg.HTTPClient)
	for range 3 {
		arrived.Add(idleConns)
		var g sync.WaitGroup
		for range idleConns {
			g.Go(func() {
				req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL, nil)
				resp, err := client.Do(req)
				if err != nil {
					t.Error(err)
					return
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
			})
		}
		g.Wait()
	}
	if n := opened.Load(); n > idleConns+idleConns/4 {
		t.Errorf("three windows of %d reads opened %d connections", idleConns, n)
	}
}

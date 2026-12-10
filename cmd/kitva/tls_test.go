//go:debug x509usefallbackroots=1

package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

type authority struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

func newAuthority(t *testing.T, name string) *authority {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: name},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, key.Public(), key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return &authority{cert: cert, key: key}
}

func (a *authority) issue(t *testing.T, serial int64, usage x509.ExtKeyUsage) (certPEM, keyPEM []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      pkix.Name{CommonName: "kitva"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{usage},
		IPAddresses:  []net.IP{net.IPv4(127, 0, 0, 1)},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, a.cert, key.Public(), a.key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
}

func (a *authority) client(t *testing.T) tls.Certificate {
	t.Helper()
	certPEM, keyPEM := a.issue(t, 200, x509.ExtKeyUsageClientAuth)
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	return pair
}

type pki struct {
	ca                        *authority
	certFile, keyFile, caFile string
}

func newPKI(t *testing.T) *pki {
	t.Helper()
	dir := t.TempDir()
	p := &pki{ca: newAuthority(t, "kitva-ca"), certFile: filepath.Join(dir, "server.crt"), keyFile: filepath.Join(dir, "server.key"), caFile: filepath.Join(dir, "ca.crt")}
	writeFile(t, p.caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: p.ca.cert.Raw}))
	p.serverCert(t, 100)
	return p
}

func (p *pki) serverCert(t *testing.T, serial int64) {
	t.Helper()
	certPEM, keyPEM := p.ca.issue(t, serial, x509.ExtKeyUsageServerAuth)
	writeFile(t, p.certFile, certPEM)
	writeFile(t, p.keyFile, keyPEM)
}

func (p *pki) clientTLS(certs ...tls.Certificate) *tls.Config {
	roots := x509.NewCertPool()
	roots.AddCert(p.ca.cert)
	return &tls.Config{RootCAs: roots, Certificates: certs, NextProtos: []string{"h2"}}
}

func writeFile(t *testing.T, name string, data []byte) {
	t.Helper()
	if err := os.WriteFile(name, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func handshake(addr string, cfg *tls.Config) (*big.Int, error) {
	conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 5 * time.Second}, "tcp", addr, cfg)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	serial := conn.ConnectionState().PeerCertificates[0].SerialNumber
	if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return serial, err
	}
	_, err = conn.Read(make([]byte, 1))
	return serial, err
}

func refused(err error) bool {
	var op *net.OpError
	return errors.As(err, &op) && op.Op == "remote error"
}

var systemRoots struct {
	once sync.Once
	ca   *authority
}

func trustedBySystem(t *testing.T) *authority {
	t.Helper()
	systemRoots.once.Do(func() {
		systemRoots.ca = newAuthority(t, "system-ca")
		roots := x509.NewCertPool()
		roots.AddCert(systemRoots.ca.cert)
		x509.SetFallbackRoots(roots)
	})
	return systemRoots.ca
}

func startTLS(t *testing.T, log *slog.Logger, args ...string) *running {
	t.Helper()
	r := startLogging(t, log, append([]string{"-memory"}, args...)...)
	eventually(t, "a ready /readyz", r, func() bool { return r.ready() == http.StatusOK })
	return r
}

func TestRunOverTLSServesAClientWhoseCertificateItsCASignedReadsWritesAndWatches(t *testing.T) {
	p := newPKI(t)
	r := startTLS(t, quiet, "-cert-file", p.certFile, "-key-file", p.keyFile, "-trusted-ca-file", p.caFile)
	c, err := clientv3.New(clientv3.Config{Endpoints: []string{r.listen}, DialTimeout: 2 * time.Second, TLS: p.clientTLS(p.ca.client(t))})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	put, err := c.Put(ctx, "/registry/k", "v")
	if err != nil {
		t.Fatalf("a put: %v", err)
	}
	got, err := c.Get(ctx, "/registry/k")
	if err != nil || len(got.Kvs) != 1 || string(got.Kvs[0].Value) != "v" {
		t.Fatalf("a get: %v %v", got, err)
	}
	w := <-c.Watch(ctx, "/registry/k", clientv3.WithRev(put.Header.Revision))
	if err := w.Err(); err != nil || len(w.Events) != 1 || string(w.Events[0].Kv.Value) != "v" {
		t.Fatalf("a watch: %v %v", w.Events, err)
	}
}

func TestRunWithCertFileAndKeyFileAloneServesTLSToAClientWithoutACertificateAndRefusesPlainText(t *testing.T) {
	p := newPKI(t)
	r := startTLS(t, quiet, "-cert-file", p.certFile, "-key-file", p.keyFile)
	if serial, err := handshake(r.listen, p.clientTLS()); err != nil || serial.Int64() != 100 {
		t.Fatalf("a client without a certificate: serial %v, %v", serial, err)
	}
	c, err := clientv3.New(clientv3.Config{Endpoints: []string{r.listen}, DialTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := c.Put(ctx, "/registry/k", "v"); err == nil {
		t.Error("a client in plain text wrote")
	}
}

func TestRunWithTrustedCAFileRefusesAClientWithoutACertificateAndOneAnotherCASigned(t *testing.T) {
	p := newPKI(t)
	r := startTLS(t, quiet, "-cert-file", p.certFile, "-key-file", p.keyFile, "-trusted-ca-file", p.caFile)
	if _, err := handshake(r.listen, p.clientTLS(p.ca.client(t))); err != nil {
		t.Fatalf("a client whose certificate the CA signed: %v", err)
	}
	if _, err := handshake(r.listen, p.clientTLS()); !refused(err) {
		t.Errorf("a client without a certificate: %v, want a refusal", err)
	}
	if _, err := handshake(r.listen, p.clientTLS(newAuthority(t, "another-ca").client(t))); !refused(err) {
		t.Errorf("a client whose certificate another CA signed: %v, want a refusal", err)
	}
}

func TestRunWithClientCertAuthAloneRefusesAClientWithoutACertificateAndOneTheSystemDoesNotTrust(t *testing.T) {
	p := newPKI(t)
	r := startTLS(t, quiet, "-cert-file", p.certFile, "-key-file", p.keyFile, "-client-cert-auth")
	if _, err := handshake(r.listen, p.clientTLS()); !refused(err) {
		t.Errorf("a client without a certificate: %v, want a refusal", err)
	}
	if _, err := handshake(r.listen, p.clientTLS(p.ca.client(t))); !refused(err) {
		t.Errorf("a client whose certificate a CA outside the system's roots signed: %v, want a refusal", err)
	}
}

func TestRunWithClientCertAuthAloneServesAClientWhoseCertificateTheSystemsRootsVerify(t *testing.T) {
	p := newPKI(t)
	r := startTLS(t, quiet, "-cert-file", p.certFile, "-key-file", p.keyFile, "-client-cert-auth")
	if _, err := handshake(r.listen, p.clientTLS(trustedBySystem(t).client(t))); err != nil {
		t.Errorf("a client whose certificate the system's roots verify: %v", err)
	}
}

func TestRunServesACertificateReplacedOnDiskAtTheNextHandshakeToAClientThatDialsAnIPAddress(t *testing.T) {
	p := newPKI(t)
	r := startTLS(t, quiet, "-cert-file", p.certFile, "-key-file", p.keyFile, "-trusted-ca-file", p.caFile)
	if host, _, _ := net.SplitHostPort(r.listen); net.ParseIP(host) == nil {
		t.Fatalf("%s is not an IP address", r.listen)
	}
	clientCert := p.ca.client(t)
	var mu sync.Mutex
	var seen []int64
	before := p.clientTLS(clientCert)
	before.VerifyConnection = func(cs tls.ConnectionState) error {
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, cs.PeerCertificates[0].SerialNumber.Int64())
		return nil
	}
	c, err := clientv3.New(clientv3.Config{Endpoints: []string{r.listen}, DialTimeout: 2 * time.Second, TLS: before})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := c.Put(ctx, "/registry/k", "v"); err != nil {
		t.Fatalf("a put: %v", err)
	}
	if serial, err := handshake(r.listen, p.clientTLS(clientCert)); err != nil || serial.Int64() != 100 {
		t.Fatalf("before the replacement: serial %v, %v", serial, err)
	}

	p.serverCert(t, 101)
	if serial, err := handshake(r.listen, p.clientTLS(clientCert)); err != nil || serial.Int64() != 101 {
		t.Errorf("after the replacement: serial %v, %v, want 101", serial, err)
	}
	if _, err := c.Get(ctx, "/registry/k"); err != nil {
		t.Errorf("a get on the connection opened before the replacement: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(seen, []int64{100}) {
		t.Errorf("the client opened before the replacement saw the serials %v, want [100] on one connection", seen)
	}
}

func TestRunFailsAHandshakeWhoseFilesCannotBeReadAndLogsItAtWarning(t *testing.T) {
	p := newPKI(t)
	var lines logged
	r := startTLS(t, slog.New(slog.NewTextHandler(&lines, nil)), "-cert-file", p.certFile, "-key-file", p.keyFile, "-trusted-ca-file", p.caFile)
	clientCert := p.ca.client(t)
	if err := os.Remove(p.keyFile); err != nil {
		t.Fatal(err)
	}
	if _, err := handshake(r.listen, p.clientTLS(clientCert)); err == nil {
		t.Error("a handshake while the key file is missing succeeded")
	}
	if text := lines.text(); !strings.Contains(text, `level=WARN msg="a handshake failed: its certificate cannot be read"`) || !strings.Contains(text, p.keyFile) {
		t.Errorf("no warning that names the key file:\n%s", text)
	}
	p.serverCert(t, 101)
	if serial, err := handshake(r.listen, p.clientTLS(clientCert)); err != nil || serial.Int64() != 101 {
		t.Errorf("once the files are back: serial %v, %v, want 101", serial, err)
	}
}

func TestRunRefusesTLSFlagsItCannotServeAndNamesTheFlag(t *testing.T) {
	p := newPKI(t)
	garbage := filepath.Join(t.TempDir(), "garbage")
	writeFile(t, garbage, []byte("not a PEM file"))
	missing := filepath.Join(t.TempDir(), "missing")
	unparsed := filepath.Join(t.TempDir(), "unparsed")
	writeFile(t, unparsed, append(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: p.ca.cert.Raw}), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte("not DER")})...))
	for _, c := range []struct {
		args []string
		flag string
	}{
		{[]string{"-cert-file", p.certFile}, "-key-file"},
		{[]string{"-key-file", p.keyFile}, "-cert-file"},
		{[]string{"-trusted-ca-file", p.caFile}, "-trusted-ca-file"},
		{[]string{"-client-cert-auth"}, "-client-cert-auth"},
		{[]string{"-cert-file", garbage, "-key-file", p.keyFile}, "-cert-file " + garbage},
		{[]string{"-cert-file", p.certFile, "-key-file", garbage}, "-key-file " + garbage},
		{[]string{"-cert-file", missing, "-key-file", p.keyFile}, "-cert-file"},
		{[]string{"-cert-file", p.certFile, "-key-file", missing}, "-key-file"},
		{[]string{"-cert-file", p.certFile, "-key-file", p.keyFile, "-trusted-ca-file", garbage}, "-trusted-ca-file"},
		{[]string{"-cert-file", p.certFile, "-key-file", p.keyFile, "-trusted-ca-file", missing}, "-trusted-ca-file"},
		{[]string{"-cert-file", p.certFile, "-key-file", p.keyFile, "-trusted-ca-file", unparsed}, "-trusted-ca-file"},
	} {
		err := start(t, append([]string{"-memory"}, c.args...)...).wait(t)
		if err == nil || !strings.Contains(err.Error(), c.flag) {
			t.Errorf("run %v: %v, want an error that names %s", c.args, err, c.flag)
		}
	}
}

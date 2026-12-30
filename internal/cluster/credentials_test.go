package cluster

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"log/slog"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc/credentials"
)

// writePeerCert writes a new CA and a certificate from it with the given serial.
func writePeerCert(t *testing.T, dir string, serial int64) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(serial), DNSNames: []string{"godo-peers"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	cert := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	for name, body := range map[string][]byte{
		"ca.crt": cert, "tls.crt": cert, "tls.key": pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}),
	} {
		if err := os.WriteFile(filepath.Join(dir, name), body, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

// A renewed certificate, even from another CA, is used without a restart. An invalid
// one does not replace it.
func TestCredentialsReload(t *testing.T) {
	dir := t.TempDir()
	writePeerCert(t, dir, 1)
	creds, err := Credentials(dir, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	// peers returns the serial that each side of a new connection saw.
	peers := func() [2]int64 {
		t.Helper()
		// Not net.Pipe: without a buffer, a failed handshake blocks both sides.
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer l.Close()
		a, err := net.Dial("tcp", l.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer a.Close()
		b, err := l.Accept()
		if err != nil {
			t.Fatal(err)
		}
		defer b.Close()
		type result struct {
			info credentials.AuthInfo
			err  error
		}
		server := make(chan result, 1)
		go func() {
			_, info, err := creds.Clone().ServerHandshake(b)
			server <- result{info, err}
		}()
		_, info, err := creds.Clone().ClientHandshake(t.Context(), "godo-peers", a)
		got := <-server
		if err != nil || got.err != nil {
			t.Fatal(err, got.err)
		}
		serial := func(info credentials.AuthInfo) int64 {
			return info.(credentials.TLSInfo).State.PeerCertificates[0].SerialNumber.Int64()
		}
		return [2]int64{serial(info), serial(got.info)}
	}
	if got := peers(); got != [2]int64{1, 1} {
		t.Fatal(got)
	}
	writePeerCert(t, dir, 2)
	if got := peers(); got != [2]int64{2, 2} {
		t.Fatal("still using the old certificate", got)
	}
	if err := os.WriteFile(filepath.Join(dir, "tls.crt"), []byte("damaged"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := peers(); got != [2]int64{2, 2} {
		t.Fatal("did not keep the last good certificate", got)
	}
}

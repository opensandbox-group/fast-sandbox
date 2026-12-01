package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestFastPathTLSReloadsServingCertificate(t *testing.T) {
	certFile, keyFile := filepath.Join(t.TempDir(), "tls.crt"), filepath.Join(t.TempDir(), "tls.key")
	generate := func(serial int64) ([]byte, []byte) {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		require.NoError(t, err)
		template := &x509.Certificate{SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: "fastpath.test"}, DNSNames: []string{"fastpath.test"}, NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
		der, err := x509.CreateCertificate(rand.Reader, template, template, key.Public(), key)
		require.NoError(t, err)
		encodedKey, err := x509.MarshalPKCS8PrivateKey(key)
		require.NoError(t, err)
		return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: encodedKey})
	}
	write := func(certPEM, keyPEM []byte) {
		require.NoError(t, os.WriteFile(keyFile, keyPEM, 0600))
		require.NoError(t, os.WriteFile(certFile, certPEM, 0600))
	}
	assertSerial := func(certificate *tls.Certificate, serial int64) {
		t.Helper()
		leaf := certificate.Leaf
		if leaf == nil {
			var err error
			leaf, err = x509.ParseCertificate(certificate.Certificate[0])
			require.NoError(t, err)
		}
		require.Equal(t, serial, leaf.SerialNumber.Int64())
	}
	certPEM, keyPEM := generate(1)
	write(certPEM, keyPEM)
	certInfo, err := os.Stat(certFile)
	require.NoError(t, err)
	keyInfo, err := os.Stat(keyFile)
	require.NoError(t, err)
	config, err := fastPathTLS(certFile, keyFile)
	require.NoError(t, err)
	require.Equal(t, uint16(tls.VersionTLS12), config.MinVersion)
	certificate, err := config.GetCertificate(&tls.ClientHelloInfo{})
	require.NoError(t, err)
	assertSerial(certificate, 1)
	// ECDSA signatures can vary in encoded length; match both original file sizes.
	var replacementCert, replacementKey []byte
	for range 100 {
		replacementCert, replacementKey = generate(2)
		if len(replacementCert) == len(certPEM) && len(replacementKey) == len(keyPEM) {
			break
		}
	}
	require.Len(t, replacementCert, len(certPEM))
	require.Len(t, replacementKey, len(keyPEM))
	write(replacementCert, replacementKey)
	require.NoError(t, os.Chtimes(certFile, certInfo.ModTime(), certInfo.ModTime()))
	require.NoError(t, os.Chtimes(keyFile, keyInfo.ModTime(), keyInfo.ModTime()))
	for path, original := range map[string]os.FileInfo{certFile: certInfo, keyFile: keyInfo} {
		current, err := os.Stat(path)
		require.NoError(t, err)
		require.Equal(t, original.Size(), current.Size())
		require.True(t, original.ModTime().Equal(current.ModTime()))
	}
	certificate, err = config.GetCertificate(&tls.ClientHelloInfo{})
	require.NoError(t, err)
	assertSerial(certificate, 2)
	require.NoError(t, os.WriteFile(certFile, []byte("invalid certificate"), 0600))
	_, err = config.GetCertificate(&tls.ClientHelloInfo{})
	require.Error(t, err)
	_, err = fastPathTLS("", "")
	require.Error(t, err)
}

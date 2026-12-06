package main

import (
	"crypto/sha256"
	"crypto/tls"
	"fmt"
	"os"
	"sync"
)

func fastPathTLS(certFile, keyFile string) (*tls.Config, error) {
	if certFile == "" || keyFile == "" {
		return nil, fmt.Errorf("FastPath TLS certificate and key are required")
	}
	var (
		mu                sync.Mutex
		cached            *tls.Certificate
		certHash, keyHash [sha256.Size]byte
	)
	load := func() (*tls.Certificate, error) {
		mu.Lock()
		defer mu.Unlock()
		certPEM, err := os.ReadFile(certFile)
		if err != nil {
			return nil, err
		}
		keyPEM, err := os.ReadFile(keyFile)
		if err != nil {
			return nil, err
		}
		// Rotation can preserve file sizes and modification times.
		newCertHash, newKeyHash := sha256.Sum256(certPEM), sha256.Sum256(keyPEM)
		if cached != nil && newCertHash == certHash && newKeyHash == keyHash {
			return cached, nil
		}
		pair, err := tls.X509KeyPair(certPEM, keyPEM)
		if err != nil {
			return nil, err
		}
		cached = &pair
		certHash, keyHash = newCertHash, newKeyHash
		return cached, nil
	}
	if _, err := load(); err != nil {
		return nil, err
	}
	return &tls.Config{
		MinVersion: tls.VersionTLS12,
		NextProtos: []string{"h2", "http/1.1"},
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			return load()
		},
	}, nil
}

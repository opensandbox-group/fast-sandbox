package main

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNormalizeSourceImage(t *testing.T) {
	for _, testCase := range []struct{ in, want string }{
		{"alpine", "docker.io/library/alpine"},
		{"alpine:3.19", "docker.io/library/alpine:3.19"},
		{"team/app", "docker.io/team/app"},
		{"localhost:5000/x", "localhost:5000/x"},
		{"127.0.0.1:5000/templates", "127.0.0.1:5000/templates"},
		{"ghcr.io/org/img:tag", "ghcr.io/org/img:tag"},
		{"docker.io/alpine:3.19", "docker.io/library/alpine:3.19"},
		{"index.docker.io/alpine:3.19", "index.docker.io/library/alpine:3.19"},
		{"registry.hub.docker.com/alpine:3.19", "registry.hub.docker.com/library/alpine:3.19"},
	} {
		require.Equal(t, testCase.want, normalizeSourceImage(testCase.in), testCase.in)
	}
}

func TestNewRepositoryMapsDockerHubHostsToRegistry1(t *testing.T) {
	for _, tc := range []struct {
		in           string
		plainHTTP    bool
		wantRegistry string
		wantRepo     string
	}{
		{in: normalizeSourceImage("alpine:3.19"), wantRegistry: "registry-1.docker.io", wantRepo: "library/alpine"},
		{in: "docker.io/library/alpine:3.19", wantRegistry: "registry-1.docker.io", wantRepo: "library/alpine"},
		{in: "index.docker.io/library/alpine:3.19", wantRegistry: "registry-1.docker.io", wantRepo: "library/alpine"},
		{in: "registry.hub.docker.com/team/app:v1", wantRegistry: "registry-1.docker.io", wantRepo: "team/app"},
		{in: "registry-1.docker.io/library/alpine:3.19", wantRegistry: "registry-1.docker.io", wantRepo: "library/alpine"},
		{in: "127.0.0.1:5000/templates:base", plainHTTP: true, wantRegistry: "127.0.0.1:5000", wantRepo: "templates"},
		{in: "ghcr.io/org/img:tag", wantRegistry: "ghcr.io", wantRepo: "org/img"},
	} {
		repo, err := newRepository(tc.in, tc.plainHTTP)
		require.NoError(t, err, tc.in)
		require.Equal(t, tc.wantRegistry, repo.Reference.Registry, tc.in)
		require.Equal(t, tc.wantRepo, repo.Reference.Repository, tc.in)
		require.Equal(t, tc.plainHTTP, repo.PlainHTTP, tc.in)
	}
}

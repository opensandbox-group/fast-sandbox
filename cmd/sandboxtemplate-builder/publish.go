package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"k8s.io/klog/v2"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/artifacts"
)

const (
	awsBin         = "aws"
	publishRetries = 3

	publishSecretKeyID     = "accessKeyId"
	publishSecretKeySecret = "secretAccessKey"
	publishSecretKeyRegion = "region"
	publishSecretKeyPoint  = "endpoint"
)

type publishCredentials struct {
	AccessKeyID     string
	SecretAccessKey string
	Endpoint        string
	Region          string
}

func loadPublishCredentials(dir string) (publishCredentials, error) {
	if dir == "" {
		return publishCredentials{}, nil
	}
	var credentials publishCredentials
	for _, entry := range []struct {
		key    string
		target *string
	}{
		{publishSecretKeyID, &credentials.AccessKeyID},
		{publishSecretKeySecret, &credentials.SecretAccessKey},
		{publishSecretKeyPoint, &credentials.Endpoint},
		{publishSecretKeyRegion, &credentials.Region},
	} {
		payload, err := os.ReadFile(filepath.Join(dir, entry.key))
		if err != nil {
			return publishCredentials{}, fmt.Errorf("read publish credential %s from %s: %w", entry.key, dir, err)
		}
		*entry.target = strings.TrimSpace(string(payload))
	}
	return credentials, nil
}

func (c publishCredentials) awsEnv() []string {
	env := setEnv(os.Environ(), "AWS_ACCESS_KEY_ID", c.AccessKeyID)
	env = setEnv(env, "AWS_SECRET_ACCESS_KEY", c.SecretAccessKey)
	env = setEnv(env, "AWS_REGION", c.Region)
	// Avoid AWS CLI v2 trailing CRC32 streaming uploads rejected by S3-compatible stores like OSS.
	return setEnv(env, "AWS_REQUEST_CHECKSUM_CALCULATION", "when_required")
}

func setEnv(env []string, key, value string) []string {
	if value == "" {
		return env
	}
	prefix := key + "="
	result := make([]string, 0, len(env)+1)
	for _, entry := range env {
		if !strings.HasPrefix(entry, prefix) {
			result = append(result, entry)
		}
	}
	return append(result, prefix+value)
}

type publishStats struct {
	objects   int
	indexKeys int
	retries   int
}

// publish uploads artifacts and checksums first, then manifest.json, and finally
// the image index so consumers never observe a partial artifact set.
func publish(ctx context.Context, spec apiv1alpha2.SandboxTemplateSpec, workdir string, manifestBytes []byte, credentials publishCredentials) (string, publishStats, error) {
	aws, err := exec.LookPath(awsBin)
	if err != nil {
		return "", publishStats{}, fmt.Errorf("aws CLI not found: %w", err)
	}
	digest := artifacts.SHA256Of(manifestBytes)
	base := strings.TrimRight(spec.Output.Publish, "/") + "/" + artifacts.Digest16(manifestBytes)
	entries := append(templateFiles(spec.Output.Mode), artifacts.SHA256SUMSName)

	// Platform AWS_ENDPOINT_URL (from controller) takes precedence over secret endpoint.
	endpoint := os.Getenv("AWS_ENDPOINT_URL")
	if endpoint == "" {
		endpoint = credentials.Endpoint
	}
	env := credentials.awsEnv()
	args := []string{"s3", "cp"}
	if endpoint != "" {
		args = append(args, "--endpoint-url", endpoint)
	}
	var stats publishStats
	for _, name := range entries {
		retries, err := uploadWithRetry(ctx, aws, args, env, filepath.Join(workdir, name), base+"/"+name, name)
		stats.retries += retries
		if err != nil {
			return "", stats, err
		}
		stats.objects++
	}
	manifestURI := base + "/" + artifacts.VMManifestName
	retries, err := uploadWithRetry(ctx, aws, args, env, filepath.Join(workdir, artifacts.VMManifestName), manifestURI, artifacts.VMManifestName)
	stats.retries += retries
	if err != nil {
		return "", stats, err
	}
	stats.objects++

	indexCount, indexRetries, err := publishImageIndex(ctx, aws, args, env, spec.Image, manifestURI, digest, spec.Output.Publish, spec.IndexKey)
	stats.indexKeys = indexCount
	stats.objects += indexCount
	stats.retries += indexRetries
	if err != nil {
		return "", stats, err
	}
	return manifestURI, stats, nil
}

func imageIndexPayload(image, manifestURI, artifactDigest string) ([]byte, error) {
	return artifacts.ImageIndexPayload(image, manifestURI, artifactDigest, time.Now())
}

// publishImageIndex writes index objects keyed by raw sha256(key) with no
// normalization, matching consumer-side SandboxSpec.Image lookups.
func publishImageIndex(ctx context.Context, aws string, args, env []string, image, manifestURI, artifactDigest, storeRoot, indexKey string) (int, int, error) {
	if strings.TrimSpace(image) == "" {
		return 0, 0, fmt.Errorf("publish image index: image reference is required (empty image would collide on the empty-hash index key)")
	}
	keys := indexKeys(image, indexKey)
	totalRetries := 0
	for _, key := range keys {
		retries, err := publishOneImageIndex(ctx, aws, args, env, key, manifestURI, artifactDigest, storeRoot)
		totalRetries += retries
		if err != nil {
			return 0, totalRetries, err
		}
	}
	return len(keys), totalRetries, nil
}

func indexKeys(image, indexKey string) []string {
	keys := []string{image}
	if key := strings.TrimSpace(indexKey); key != "" && key != image {
		keys = append(keys, key)
	}
	return keys
}

func publishOneImageIndex(ctx context.Context, aws string, args, env []string, key, manifestURI, artifactDigest, storeRoot string) (int, error) {
	payload, err := imageIndexPayload(key, manifestURI, artifactDigest)
	if err != nil {
		return 0, err
	}
	local, err := os.CreateTemp("", "fc-image-index-*.json")
	if err != nil {
		return 0, err
	}
	defer os.Remove(local.Name())
	if _, err := local.Write(payload); err != nil {
		_ = local.Close()
		return 0, err
	}
	if err := local.Close(); err != nil {
		return 0, err
	}
	objectKey := "index/" + artifacts.ImageIndexKey(key) + ".json"
	target := strings.TrimRight(storeRoot, "/") + "/" + objectKey
	return uploadWithRetry(ctx, aws, args, env, local.Name(), target, objectKey)
}

func uploadWithRetry(ctx context.Context, aws string, args, env []string, local, target, name string) (int, error) {
	backoff := 2 * time.Second
	var lastErr error
	retries := 0
	for attempt := 0; attempt <= publishRetries; attempt++ {
		if attempt > 0 {
			retries++
			select {
			case <-time.After(backoff):
			case <-ctx.Done():
				return retries, ctx.Err()
			}
			backoff *= 2
		}
		command := exec.CommandContext(ctx, aws, append(args, local, target)...)
		command.Env = env
		output, err := command.CombinedOutput()
		if err == nil {
			return retries, nil
		}
		lastErr = fmt.Errorf("publish %s: %w: %s", name, err, output)
		if strings.Contains(string(output), "A client error") {
			return retries, lastErr
		}
		klog.InfoS("publish attempt failed, retrying", "object", name, "attempt", attempt+1, "maxAttempts", publishRetries+1, "err", err)
	}
	return retries, lastErr
}

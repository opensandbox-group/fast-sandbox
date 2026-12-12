package agent

// publish.go implements the node-side artifact-set publication for live
// Sandbox snapshots. The layout and upload order are byte-identical to the
// golden-image builder (cmd/sandboxtemplate-builder publish stage): the
// per-build namespace is the first 16 hex chars of the manifest document's
// SHA-256, artifacts and SHA256SUMS upload first, the manifest last within
// the namespace, and the image index object last overall. Unlike a
// SandboxTemplate build, a snapshot publishes ONLY the index key given by
// the caller (the template name) — never a default sha256(image) key,
// which would alias and pollute the source golden image (last-writer-wins).

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"k8s.io/klog/v2"

	"fast-sandbox/internal/artifacts"
	"fast-sandbox/internal/observability"
	agentprotocol "fast-sandbox/internal/runtime/firecracker/agent/protocol"
)

// publishVaultName / publishPolicyName are the optional state bundle files
// of a snapshot set (checkpoint vault; recorded policy on checkpoint AND
// template sets): uploaded when staged next to the manifest. The names are
// owned by the shared protocol package — the driver stages and the pull
// layer materializes the same bytes under the same names.
const (
	publishVaultName  = agentprotocol.VaultBundleName
	publishPolicyName = agentprotocol.PolicyBundleName
)

// publishManifestName is the commit-point document of the artifact set.
const publishManifestName = "manifest.json"

// PublishResult reports one successful publication.
type PublishResult struct {
	ManifestRef    string
	ArtifactDigest string
}

// preparedPublish carries the validated staging set and its deterministic
// identity, computed without any network I/O. The upload later lands at
// exactly the advertised reference.
type preparedPublish struct {
	result  PublishResult
	base    string
	entries []string
}

// preparePublish validates the staged artifact set and derives its immutable
// identity: the manifest digest and the store address the manifest will be
// published under. It performs no S3 I/O, so the driver may advertise the
// result (with a pre-publish local cache commit) before the upload runs.
func (c *Client) preparePublish(ctx context.Context, kind, key, dir string) (preparedPublish, error) {
	if !c.s3.writable() {
		return preparedPublish{}, ErrNotWritable
	}
	if kind == "" {
		kind = agentprotocol.PublishKindTemplate
	}
	switch kind {
	case agentprotocol.PublishKindTemplate:
		if strings.TrimSpace(key) == "" {
			return preparedPublish{}, fmt.Errorf("publish key is required for a template artifact set")
		}
	case agentprotocol.PublishKindCheckpoint:
		if strings.TrimSpace(key) != "" {
			return preparedPublish{}, fmt.Errorf("checkpoint artifact sets publish no image index; key must be empty")
		}
	default:
		return preparedPublish{}, fmt.Errorf("unknown publish kind %q", kind)
	}
	manifestBytes, err := os.ReadFile(filepath.Join(dir, publishManifestName))
	if err != nil {
		return preparedPublish{}, fmt.Errorf("read staged manifest: %w", err)
	}
	document, err := parseManifest(manifestBytes)
	if err != nil {
		return preparedPublish{}, err
	}
	files, err := document.nativeFiles()
	if err != nil {
		return preparedPublish{}, err
	}
	if artifacts.VMManifest(document).IsRootfsOnly() {
		if err := validateRootfsStaging(document, kind, dir); err != nil {
			return preparedPublish{}, err
		}
	}
	artifactDigest := artifacts.SHA256Of(manifestBytes)
	base := artifacts.Digest16(manifestBytes)

	// Artifacts and SHA256SUMS first: the namespace stays incomplete (and
	// unaddressable) until the manifest lands. The optional state bundle
	// files (vault, recorded policy) join the artifact uploads when staged —
	// any stat failure other than absence fails the publish, since the
	// staged manifest and SHA256SUMS already reference the files and a
	// stranded member would break the cross-node resume.
	entries := make([]string, 0, len(files)+3)
	for _, file := range files {
		entries = append(entries, file.publish)
	}
	for _, bundleName := range []string{publishVaultName, publishPolicyName} {
		if _, err := os.Stat(filepath.Join(dir, bundleName)); err == nil {
			entries = append(entries, bundleName)
		} else if !errors.Is(err, os.ErrNotExist) {
			klog.FromContext(ctx).Error(err, "runtime-agent publish failed", "kind", kind, "key", key, "file", bundleName)
			return preparedPublish{}, fmt.Errorf("stat staged %s: %w", bundleName, err)
		}
	}
	entries = append(entries, artifacts.SHA256SUMSName)
	return preparedPublish{
		result: PublishResult{
			ManifestRef:    c.s3.storeRootURI() + "/" + base + "/" + publishManifestName,
			ArtifactDigest: artifactDigest,
		},
		base:    base,
		entries: entries,
	}, nil
}

// PreparePublishImage validates a staged artifact set and returns the
// manifest reference and digest the subsequent PublishImage will produce,
// without uploading anything.
func (c *Client) PreparePublishImage(ctx context.Context, kind, key, dir string) (_ PublishResult, resultErr error) {
	ctx, span := observability.Start(ctx, "runtime-agent.prepare-publish",
		attribute.String("fast_sandbox.publish_kind", kind),
	)
	defer func() { observability.End(span, resultErr) }()
	prepared, err := c.preparePublish(ctx, kind, key, dir)
	if err != nil {
		return PublishResult{}, err
	}
	return prepared.result, nil
}

// PublishImage uploads the artifact set staged in dir to the configured
// store and returns the manifest reference and digest. It is synchronous:
// multi-GiB memory files legitimately take minutes. kind selects the
// publication mode: a template set (default) requires key and writes the
// image index last; a checkpoint set carries no key and writes no index —
// the instance-private set is addressed by its returned ref + digest.
func (c *Client) PublishImage(ctx context.Context, kind, key, dir string) (_ PublishResult, resultErr error) {
	ctx, span := observability.Start(ctx, "runtime-agent.publish",
		attribute.String("fast_sandbox.publish_kind", kind),
	)
	defer func() { observability.End(span, resultErr) }()
	prepared, err := c.preparePublish(ctx, kind, key, dir)
	if err != nil {
		return PublishResult{}, err
	}
	base := prepared.base
	manifestURI := prepared.result.ManifestRef
	artifactDigest := prepared.result.ArtifactDigest
	entries := prepared.entries
	started := time.Now()
	span.SetAttributes(
		attribute.String("fast_sandbox.artifact_digest", artifactDigest),
		attribute.Int("fast_sandbox.file_count", len(entries)+1),
	)
	for _, name := range entries {
		if err := c.putFile(ctx, dir, name, base+"/"+name); err != nil {
			klog.FromContext(ctx).Error(err, "runtime-agent publish failed", "kind", kind, "key", key, "file", name, "elapsed", time.Since(started).String())
			return PublishResult{}, fmt.Errorf("publish %s: %w", name, err)
		}
	}
	if err := c.putFile(ctx, dir, publishManifestName, base+"/"+publishManifestName); err != nil {
		klog.FromContext(ctx).Error(err, "runtime-agent publish failed", "kind", kind, "key", key, "file", publishManifestName, "elapsed", time.Since(started).String())
		return PublishResult{}, fmt.Errorf("publish manifest: %w", err)
	}
	if kind == agentprotocol.PublishKindCheckpoint {
		// No index: the set is complete and addressed by ref + digest only.
		klog.FromContext(ctx).Info("runtime-agent publish completed", "kind", kind, "manifestRef", manifestURI, "elapsed", time.Since(started).String())
		return PublishResult{ManifestRef: manifestURI, ArtifactDigest: artifactDigest}, nil
	}

	// The index is written last overall: a consumer that resolves the key is
	// guaranteed a complete artifact set. The payload's image field equals
	// the key so pull-side byte matching works unchanged.
	indexPayload, err := artifacts.ImageIndexPayload(key, manifestURI, artifactDigest, nowFunc())
	if err != nil {
		return PublishResult{}, err
	}
	indexKey := "index/" + artifacts.ImageIndexKey(key) + ".json"
	payload := string(indexPayload)
	indexCtx, indexSpan := observability.Start(ctx, "runtime-agent.publish.index",
		attribute.Int64("fast_sandbox.size_bytes", int64(len(payload))),
	)
	indexErr := c.s3.put(indexCtx, indexKey, int64(len(payload)), func() (io.ReadCloser, error) {
		return io.NopCloser(strings.NewReader(payload)), nil
	})
	observability.End(indexSpan, indexErr)
	if indexErr != nil {
		klog.FromContext(ctx).Error(indexErr, "runtime-agent publish failed", "kind", kind, "key", key, "file", indexKey, "elapsed", time.Since(started).String())
		return PublishResult{}, fmt.Errorf("publish index: %w", indexErr)
	}
	klog.FromContext(ctx).Info("runtime-agent publish completed", "kind", kind, "key", key, "manifestRef", manifestURI, "elapsed", time.Since(started).String())
	return PublishResult{ManifestRef: manifestURI, ArtifactDigest: artifactDigest}, nil
}

// putFile streams one staged file into the store under a store-relative
// key. Single PUT retries reopen the file because net/http closes request
// bodies. Multipart retries create a fresh section reader for each attempt.
func (c *Client) putFile(ctx context.Context, dir, name, storeKey string) (resultErr error) {
	path := filepath.Join(dir, name)
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	ctx, span := observability.Start(ctx, "runtime-agent.publish.file",
		attribute.String("fast_sandbox.artifact_file", name),
		attribute.Int64("fast_sandbox.size_bytes", info.Size()),
	)
	defer func() { observability.End(span, resultErr) }()
	if info.Size() > maxSinglePUTSize {
		file, err := os.Open(path)
		if err != nil {
			return err
		}
		defer file.Close()
		return c.s3.putMultipart(ctx, storeKey, file, info.Size(), multipartPartSize(info.Size()))
	}
	return c.s3.put(ctx, storeKey, info.Size(), func() (io.ReadCloser, error) {
		return os.Open(path)
	})
}

// nowFunc is the publish clock; factored for tests.
var nowFunc = time.Now

func validateRootfsStaging(document manifest, kind, dir string) error {
	if kind == agentprotocol.PublishKindCheckpoint {
		return fmt.Errorf("rootfsOnly cannot be published as a checkpoint")
	}
	// Reject mixed staging directories rather than silently ignoring VM state.
	for _, name := range []string{manifestVMStateName, manifestMemoryName} {
		if _, err := os.Lstat(filepath.Join(dir, name)); err == nil {
			return fmt.Errorf("rootfsOnly staging contains %s", name)
		} else if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("stat staged %s: %w", name, err)
		}
	}
	// All declared members must exist before making any part of this set public.
	members, err := document.downloadFiles()
	if err != nil {
		return err
	}
	for _, member := range members {
		info, err := os.Stat(filepath.Join(dir, member.publish))
		if err != nil {
			return fmt.Errorf("stat staged %s: %w", member.publish, err)
		}
		if !info.Mode().IsRegular() || info.Size() != member.sizeBytes {
			return fmt.Errorf("staged %s has invalid type or size", member.publish)
		}
	}
	return nil
}

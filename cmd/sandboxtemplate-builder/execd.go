package main

import (
	"archive/tar"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"strings"

	"github.com/google/go-containerregistry/pkg/authn"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"k8s.io/klog/v2"
)

var (
	maxExecdLayers, maxExecdTarEntries                                       = 128, 100_000
	maxExecdAssetBytes, maxExecdUncompressedBytes, maxExecdConfigBytes int64 = 256 << 20, 512 << 20, 1 << 20
	execdAncestors                                                           = map[string]bool{
		"usr":               true,
		"usr/local":         true,
		"usr/local/libexec": true,
		"usr/local/bin":     true,
	}
)

type extractedAsset struct {
	payload       []byte
	link, invalid string
}

type manifestLimitTransport int64

func (limit manifestLimitTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := remote.DefaultTransport.RoundTrip(req)
	if err != nil || resp == nil {
		return resp, err
	}
	if i := strings.LastIndex(req.URL.Path, "/manifests/"); (i < 0 || strings.Contains(req.URL.Path[i+len("/manifests/"):], "/")) && !strings.Contains(req.Header.Get("Accept"), "manifest") {
		return resp, nil
	}
	if resp.ContentLength > int64(limit) {
		if resp.Body != nil {
			_ = resp.Body.Close()
		}
		return nil, fmt.Errorf("execd manifest exceeds limit %d bytes", limit)
	} else if resp.Body != nil {
		resp.Body = http.MaxBytesReader(nil, resp.Body, int64(limit))
	}
	return resp, nil
}

func cleanTarPath(parentPath, raw string, allowParent bool) (string, bool) {
	if strings.ContainsRune(raw, '\x00') {
		return "", false
	}
	var parts []string
	if i := strings.LastIndexByte(parentPath, '/'); allowParent && i > 0 && !strings.HasPrefix(raw, "/") {
		parts = strings.Split(parentPath[:i], "/")
	}
	pushed := false
	for _, p := range strings.Split(raw, "/") {
		if p == ".." && (!allowParent || pushed || len(parts) == 0) {
			return "", false
		} else if p == ".." {
			parts = parts[:len(parts)-1]
		} else if p != "" && p != "." {
			pushed, parts = true, append(parts, p)
		}
	}
	return strings.Join(parts, "/"), true
}

func extractExecdWithPlainHTTP(ctx context.Context, image, destination string, plainHTTP bool) error {
	reference, err := parseOverlayBDReference(image, plainHTTP)
	if err != nil {
		return err
	}
	img, err := remote.Image(reference,
		remote.WithContext(ctx),
		remote.WithAuthFromKeychain(authn.DefaultKeychain),
		remote.WithPlatform(linuxAMD64),
		remote.WithTransport(manifestLimitTransport(maxExecdConfigBytes)))
	if err != nil {
		return fmt.Errorf("pull execd %q: %w", image, err)
	}
	return extractExecdImage(img, destination)
}

type execdExtractState struct {
	want                                  map[string]string
	entries                               map[string]extractedAsset
	remBytes, remLogical, totalCompressed int64
	totalEntries                          int
}

func extractExecdImage(img v1.Image, destination string) error {
	if err := os.RemoveAll(destination); err != nil {
		return err
	}
	m, cfg := v1.Manifest{}, v1.ConfigFile{}
	if rawM, err := img.RawManifest(); err != nil {
		return fmt.Errorf("read execd manifest: %w", err)
	} else if int64(len(rawM)) > maxExecdConfigBytes || json.Unmarshal(rawM, &m) != nil || m.Config.Size < 0 || m.Config.Size > maxExecdConfigBytes || len(m.Layers) > maxExecdLayers {
		return fmt.Errorf("execd manifest exceeds limits")
	}
	if rawCfg, err := img.RawConfigFile(); err != nil {
		return fmt.Errorf("read execd config: %w", err)
	} else if int64(len(rawCfg)) > maxExecdConfigBytes || json.Unmarshal(rawCfg, &cfg) != nil || cfg.OS != linuxAMD64.OS || cfg.Architecture != linuxAMD64.Architecture {
		return fmt.Errorf("invalid execd image config (size=%d, platform=%s/%s)", len(rawCfg), cfg.OS, cfg.Architecture)
	}
	layers, err := img.Layers()
	if err != nil {
		return err
	}
	want := make(map[string]string, len(execdAssets))
	for _, asset := range execdAssets {
		want[asset.imagePath] = asset.destName
	}
	state := &execdExtractState{
		want:       want,
		entries:    map[string]extractedAsset{},
		remBytes:   maxExecdUncompressedBytes,
		remLogical: maxExecdUncompressedBytes,
	}
	for i, layer := range layers {
		if err := state.applyLayer(i, layer); err != nil {
			return err
		}
	}
	resolved, err := resolveExecdAssets(state.entries, state.want)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(destination, 0o750); err != nil {
		return err
	}
	destRoot, err := os.OpenRoot(destination)
	if err != nil {
		_ = os.RemoveAll(destination)
		return err
	}
	for imgPath, destName := range state.want {
		if payload, ok := resolved[imgPath]; ok && err == nil {
			err = writeTrustedExecdFile(destRoot, destName, payload, 0o755)
		}
	}
	if err = errors.Join(err, destRoot.Close()); err != nil {
		_ = os.RemoveAll(destination)
		return err
	}
	klog.InfoS("execd assets extracted", "count", len(resolved), "layers", len(layers))
	return nil
}

func (s *execdExtractState) applyLayer(i int, layer v1.Layer) error {
	size, err := layer.Size()
	if err != nil {
		return fmt.Errorf("execd layer %d size: %w", i, err)
	}
	if size < 0 || size > maxExecdUncompressedBytes-s.totalCompressed {
		return fmt.Errorf("execd layer %d compressed size %d exceeds limit %d", i, size, maxExecdUncompressedBytes)
	}
	s.totalCompressed += size
	reader, err := layer.Uncompressed()
	if err != nil {
		return err
	}
	lr := &io.LimitedReader{R: reader, N: s.remBytes + 1}
	tarReader, whiteouts, layerEntries, layerErr := tar.NewReader(lr), []string(nil), map[string]extractedAsset{}, error(nil)
	for {
		header, err := tarReader.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			layerErr = err
			break
		}
		if layerErr = s.applyTarEntry(tarReader, header, layerEntries, &whiteouts); layerErr != nil {
			break
		}
	}
	if layerErr == nil {
		_, layerErr = io.Copy(io.Discard, lr)
	}
	if err := errors.Join(layerErr, reader.Close()); lr.N <= 0 {
		return fmt.Errorf("execd image exceeds limit %d bytes", maxExecdUncompressedBytes)
	} else if err != nil {
		return err
	}
	s.remBytes = lr.N - 1
	for _, wh := range whiteouts {
		maps.DeleteFunc(s.entries, func(p string, _ extractedAsset) bool {
			return wh == "/" || p == wh || strings.HasPrefix(p, strings.TrimSuffix(wh, "/")+"/")
		})
	}
	maps.Copy(s.entries, layerEntries)
	return nil
}

func (s *execdExtractState) applyTarEntry(tarReader *tar.Reader, header *tar.Header, layerEntries map[string]extractedAsset, whiteouts *[]string) error {
	if s.totalEntries++; s.totalEntries > maxExecdTarEntries {
		return fmt.Errorf("execd image exceeds limit %d tar entries", maxExecdTarEntries)
	}
	cleaned, ok := cleanTarPath("", header.Name, false)
	if !ok {
		return fmt.Errorf("invalid tar path %q", header.Name)
	} else if cleaned == "" {
		return nil
	}
	for p := range s.want {
		if strings.HasPrefix(cleaned, p+"/") {
			layerEntries[p] = extractedAsset{invalid: "implied directory"}
		}
	}
	if idx := strings.LastIndexByte(cleaned, '/'); strings.HasPrefix(cleaned[idx+1:], ".wh.") {
		dir, base := cleaned[:idx+1], cleaned[idx+1:]
		if base == ".wh..wh..opq" || !strings.HasPrefix(base, ".wh..wh.") {
			if header.Typeflag != tar.TypeReg || header.Size != 0 || strings.HasSuffix(header.Name, "/") || base == ".wh." {
				return fmt.Errorf("invalid whiteout %q", header.Name)
			} else if base != ".wh..wh..opq" {
				*whiteouts = append(*whiteouts, dir+strings.TrimPrefix(base, ".wh."))
			} else {
				*whiteouts = append(*whiteouts, strings.TrimSuffix(dir, "/")+"/")
			}
		}
		return nil
	}
	if execdAncestors[cleaned] {
		layerEntries[cleaned] = extractedAsset{}
		if header.Typeflag != tar.TypeDir {
			layerEntries[cleaned] = extractedAsset{invalid: fmt.Sprintf("type %q", header.Typeflag)}
			*whiteouts = append(*whiteouts, cleaned+"/")
		}
		return nil
	}
	if _, ok := s.want[cleaned]; !ok || layerEntries[cleaned].invalid == "implied directory" {
		return nil
	}
	if header.Typeflag != tar.TypeReg || strings.HasSuffix(header.Name, "/") {
		layerEntries[cleaned] = s.extractLink(cleaned, header, layerEntries)
		return nil
	}
	if header.Size < 0 || header.Size > maxExecdAssetBytes || header.Size > s.remLogical {
		return fmt.Errorf("execd asset %q size %d exceeds limit", "/"+cleaned, header.Size)
	}
	s.remLogical -= header.Size
	payload, err := io.ReadAll(io.LimitReader(tarReader, header.Size+1))
	if err != nil {
		return fmt.Errorf("read execd asset %q: %w", "/"+cleaned, err)
	}
	if int64(len(payload)) != header.Size {
		return fmt.Errorf("read execd asset %q: got %d/%d bytes", "/"+cleaned, len(payload), header.Size)
	}
	layerEntries[cleaned] = extractedAsset{payload: payload}
	return nil
}

func (s *execdExtractState) extractLink(cleaned string, header *tar.Header, layerEntries map[string]extractedAsset) extractedAsset {
	entry := extractedAsset{invalid: fmt.Sprintf("type %q", header.Typeflag)}
	isSym := header.Typeflag == tar.TypeSymlink
	if (!isSym && header.Typeflag != tar.TypeLink) || strings.HasSuffix(header.Name, "/") || strings.HasSuffix(header.Linkname, "/") {
		return entry
	}
	target, ok := cleanTarPath(cleaned, header.Linkname, isSym)
	if !ok || s.want[target] == "" {
		return entry
	}
	if isSym {
		return extractedAsset{link: target}
	}
	if t := layerEntries[target]; t.invalid == "" && t.link == "" && len(t.payload) > 0 {
		return extractedAsset{payload: t.payload}
	}
	return entry
}

func resolveExecdAssets(entries map[string]extractedAsset, want map[string]string) (map[string][]byte, error) {
	resolved, totalOutput := make(map[string][]byte, len(want)), int64(0)
	for imgPath, destName := range want {
		if _, ok := entries[imgPath]; !ok {
			if destName == execdAssetName {
				return nil, fmt.Errorf("execd image is missing required %q binary", "/"+imgPath)
			}
			continue
		}
		payload, err := resolveExecdAsset(entries, imgPath, len(want))
		if err != nil {
			return nil, err
		}
		if int64(len(payload)) > maxExecdUncompressedBytes-totalOutput {
			return nil, fmt.Errorf("execd extracted assets exceed limit %d bytes", maxExecdUncompressedBytes)
		}
		totalOutput, resolved[imgPath] = totalOutput+int64(len(payload)), payload
	}
	return resolved, nil
}

func resolveExecdAsset(entries map[string]extractedAsset, imgPath string, maxHops int) ([]byte, error) {
	for cur, hops := imgPath, 0; ; hops++ {
		entry, ok := entries[cur]
		if !ok || hops > maxHops {
			return nil, fmt.Errorf("execd asset %q invalid symlink target %q (missing=%t)", "/"+imgPath, "/"+cur, !ok)
		}
		for i := strings.LastIndexByte(cur, '/'); i > 0; i = strings.LastIndexByte(cur[:i], '/') {
			if reason := entries[cur[:i]].invalid; reason != "" {
				return nil, fmt.Errorf("execd asset %q has non-directory ancestor %q (%s)", "/"+cur, "/"+cur[:i], reason)
			}
		}
		if entry.invalid != "" || (entry.link == "" && len(entry.payload) == 0) {
			return nil, fmt.Errorf("execd asset %q must be a non-empty regular file (invalid=%q, size=%d)", "/"+cur, entry.invalid, len(entry.payload))
		}
		if entry.link == "" {
			return entry.payload, nil
		}
		cur = entry.link
	}
}

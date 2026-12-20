package juicefs

import (
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	volumecatalog "fast-sandbox/internal/volume/catalog"
)

// ParsedConfig captures the coherence-relevant fields from .jfs.config (EE) or .config (CE).
type ParsedConfig struct {
	Path      string
	Writeback bool
	OpenCache float64
}

const (
	reasonJuiceFSConfigInvalid = "JuiceFSConfigInvalid"
	reasonJuiceFSConfigMissing = "JuiceFSConfigMissing"
)

// InspectConfig reads and validates .jfs.config or .config beneath mountPath.
// Both nested (Chunk.Writeback, Meta.OpenCache) and top-level layouts are
// supported. Missing, unreadable, or malformed config files fail closed.
func InspectConfig(mountPath string) (ParsedConfig, string, error) {
	cfgPath, found, err := volumecatalog.FindJuiceFSConfig(mountPath)
	if err != nil {
		return ParsedConfig{}, reasonJuiceFSConfigInvalid, err
	}
	if !found {
		return ParsedConfig{}, reasonJuiceFSConfigMissing, fmt.Errorf("missing JuiceFS config (.jfs.config or .config) in %q", mountPath)
	}
	data, err := os.ReadFile(cfgPath) //nolint:gosec // validated mountPath config file
	if err != nil {
		return ParsedConfig{}, reasonJuiceFSConfigInvalid, fmt.Errorf("read juicefs config %q: %w", cfgPath, err)
	}
	parsed, err := ParseConfigJSON(data)
	if err != nil {
		return ParsedConfig{}, reasonJuiceFSConfigInvalid, fmt.Errorf("parse juicefs config %q: %w", cfgPath, err)
	}
	parsed.Path = cfgPath
	if parsed.Writeback {
		return parsed, "JuiceFSWritebackEnabled", fmt.Errorf("juicefs mount at %q has writeback=true (must be false for cross-node coherence)", mountPath)
	}
	if parsed.OpenCache > 0 {
		return parsed, "JuiceFSOpenCacheEnabled", fmt.Errorf("juicefs mount at %q has openCache=%v (must be 0 for cross-node coherence)", mountPath, parsed.OpenCache)
	}
	return parsed, "", nil
}

// ParseConfigJSON decodes coherence fields across CE/EE nested and top-level
// JSON shapes (case-insensitive via encoding/json, plus snake_case open_cache).
func ParseConfigJSON(data []byte) (ParsedConfig, error) {
	var raw struct {
		Writeback      *bool           `json:"writeback"`
		OpenCache      json.RawMessage `json:"openCache"`
		OpenCacheSnake json.RawMessage `json:"open_cache"`
		Chunk          *struct {
			Writeback *bool `json:"writeback"`
		} `json:"chunk"`
		Meta *struct {
			OpenCache      json.RawMessage `json:"openCache"`
			OpenCacheSnake json.RawMessage `json:"open_cache"`
		} `json:"meta"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return ParsedConfig{}, err
	}

	var out ParsedConfig
	if raw.Chunk != nil && raw.Chunk.Writeback != nil {
		out.Writeback = *raw.Chunk.Writeback
	} else if raw.Writeback != nil {
		out.Writeback = *raw.Writeback
	}

	var metaOpenCache, metaOpenCacheSnake json.RawMessage
	if raw.Meta != nil {
		metaOpenCache = raw.Meta.OpenCache
		metaOpenCacheSnake = raw.Meta.OpenCacheSnake
	}
	openCacheRaw := firstNonEmptyJSON(
		metaOpenCache,
		metaOpenCacheSnake,
		raw.OpenCache,
		raw.OpenCacheSnake,
	)
	if len(openCacheRaw) > 0 {
		val, err := parseOpenCache(openCacheRaw)
		if err != nil {
			return ParsedConfig{}, fmt.Errorf("invalid openCache %s: %w", string(openCacheRaw), err)
		}
		out.OpenCache = val
	}
	return out, nil
}

func firstNonEmptyJSON(candidates ...json.RawMessage) json.RawMessage {
	for _, c := range candidates {
		trimmed := strings.TrimSpace(string(c))
		if trimmed != "" && trimmed != "null" {
			return c
		}
	}
	return nil
}

func parseOpenCache(raw json.RawMessage) (float64, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return 0, nil
	}
	if strings.HasPrefix(trimmed, `"`) {
		s, err := strconv.Unquote(trimmed)
		if err != nil {
			return 0, err
		}
		s = strings.TrimSpace(s)
		if s == "" || s == "0" {
			return 0, nil
		}
		d, err := time.ParseDuration(s)
		if err != nil {
			return 0, err
		}
		if d < 0 {
			return 0, fmt.Errorf("negative duration %q", s)
		}
		return d.Seconds(), nil
	}
	v, err := strconv.ParseFloat(trimmed, 64)
	if err != nil {
		return 0, err
	}
	if v < 0 {
		return 0, fmt.Errorf("negative value %v", v)
	}
	return v, nil
}

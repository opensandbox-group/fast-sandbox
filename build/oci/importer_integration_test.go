package oci_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestNativeRawImporterRoundTrip(t *testing.T) {
	if os.Getenv("FAST_SANDBOX_TEST_NATIVE_OCI") != "1" {
		t.Skip("requires the built OCI native tools")
	}
	dir := t.TempDir()
	source := filepath.Join(dir, "source.raw")
	file, err := os.Create(source)
	require.NoError(t, err)
	require.NoError(t, file.Truncate(1<<20))
	_, err = file.WriteAt(bytes.Repeat([]byte("checkpoint-data"), 256), 4096)
	require.NoError(t, err)
	require.NoError(t, file.Close())
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	commit := filepath.Join(dir, "sealed.commit")
	output, err := exec.CommandContext(ctx, "overlaybd-import-raw", source, filepath.Join(dir, "data"), filepath.Join(dir, "index"), commit).CombinedOutput()
	require.NoError(t, err, "%s", output)
	// The importer reopens the sealed layer and verifies every byte against
	// the source before emitting this marker, including skipped sparse holes.
	require.Contains(t, string(output), "OVERLAYBD_IMPORT_SUCCEEDED logical_bytes=1048576")
	require.FileExists(t, commit)
}

func nativeImporterTools(t *testing.T) {
	t.Helper()
	if os.Getenv("FAST_SANDBOX_TEST_NATIVE_OCI") != "1" {
		t.Skip("requires the importer-test OCI image target")
	}
	for _, tool := range []string{"overlaybd-import-raw", "overlaybd-commit", "overlaybd-import-raw-test"} {
		_, err := exec.LookPath(tool)
		require.NoError(t, err)
	}
}

func importRaw(t *testing.T, source, dir string, env ...string) (string, string, error) {
	t.Helper()
	command := exec.CommandContext(t.Context(), "overlaybd-import-raw", source, filepath.Join(dir, "data"), filepath.Join(dir, "index"), filepath.Join(dir, "sealed"))
	command.Env = append(os.Environ(), env...)
	output, err := command.CombinedOutput()
	return filepath.Join(dir, "sealed"), string(output), err
}

func runNative(t *testing.T, tool string, args ...string) string {
	t.Helper()
	output, err := exec.CommandContext(t.Context(), tool, args...).CombinedOutput()
	require.NoError(t, err, "%s", output)
	return string(output)
}

func compareFiles(t *testing.T, want, got string) {
	t.Helper()
	// cmp reads the entire logical stream independently of the sparse verifier.
	runNative(t, "cmp", want, got)
}

func compressAndExport(t *testing.T, sealed, dir string) string {
	t.Helper()
	compressed := filepath.Join(dir, "layer.zfile")
	digestPath := filepath.Join(dir, "layer.digest")
	runNative(t, "overlaybd-commit", "-z", "--bs", "64", "--digest-file", digestPath, "--commit_sealed", sealed, compressed)
	rawDigest, err := os.ReadFile(digestPath)
	require.NoError(t, err)
	file, err := os.Open(compressed)
	require.NoError(t, err)
	hash := sha256.New()
	_, err = io.Copy(hash, file)
	require.NoError(t, file.Close())
	require.NoError(t, err)
	require.Equal(t, fmt.Sprintf("sha256:%x", hash.Sum(nil)), strings.TrimSpace(string(rawDigest)))
	restored := filepath.Join(dir, "restored.raw")
	runNative(t, "overlaybd-import-raw-test", "export", compressed, restored)
	return restored
}

func TestNativeSparseImporter(t *testing.T) {
	nativeImporterTools(t)
	const window = 4 << 20
	for _, name := range []string{"all-holes", "boundaries", "allocated-zeros", "dense"} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			source := filepath.Join(dir, "source.raw")
			file, err := os.Create(source)
			require.NoError(t, err)
			const size = 16*window + 512
			require.NoError(t, file.Truncate(size))
			switch name {
			case "boundaries":
				for _, offset := range []int64{0, window - 512, window, 7*window + 512, size - 512} {
					_, err := file.WriteAt(bytes.Repeat([]byte{byte(offset/window + 1)}, 512), offset)
					require.NoError(t, err)
				}
			case "allocated-zeros":
				_, err := file.WriteAt(make([]byte, window), 3*window)
				require.NoError(t, err)
			case "dense":
				block := bytes.Repeat([]byte("native-lsmt"), window/11+1)[:window]
				for offset := int64(0); offset < size; offset += window {
					_, err := file.WriteAt(block[:min(int64(len(block)), size-offset)], offset)
					require.NoError(t, err)
				}
			}
			require.NoError(t, file.Close())
			sealed, output, err := importRaw(t, source, dir)
			require.NoError(t, err, output)
			if name == "all-holes" {
				require.Contains(t, output, "stored_bytes=0 mappings=0 scanned_bytes=0")
			}
			if name == "boundaries" {
				// SEEK_DATA may conservatively overreport allocations, but these
				// widely separated extents must not scan the complete 64 MiB disk.
				match := regexp.MustCompile(`scanned_bytes=(\d+)`).FindStringSubmatch(output)
				require.Len(t, match, 2)
				scanned, err := strconv.ParseInt(match[1], 10, 64)
				require.NoError(t, err)
				require.Less(t, scanned, int64(size/2))
			}
			compareFiles(t, source, compressAndExport(t, sealed, dir))
		})
	}
}

func TestNativeImporterVerifierDetectsMissingAndUnexpectedMappings(t *testing.T) {
	nativeImporterTools(t)
	for _, missing := range []bool{false, true} {
		t.Run(fmt.Sprintf("missing-%t", missing), func(t *testing.T) {
			dir := t.TempDir()
			source := filepath.Join(dir, "source.raw")
			file, err := os.Create(source)
			require.NoError(t, err)
			require.NoError(t, file.Truncate(32<<20))
			if !missing {
				_, err = file.WriteAt([]byte("nonzero"), 16<<20)
				require.NoError(t, err)
			}
			sealed, output, err := importRaw(t, source, dir)
			require.NoError(t, err, output)
			if missing {
				_, err = file.WriteAt([]byte("nonzero"), 16<<20)
				require.NoError(t, err)
			} else {
				// Truncate and re-extend makes the entire source a true hole.
				require.NoError(t, file.Truncate(0))
				require.NoError(t, file.Truncate(32<<20))
			}
			require.NoError(t, file.Close())
			result, err := exec.CommandContext(t.Context(), "overlaybd-import-raw-test", "verify", source, sealed).CombinedOutput()
			require.Error(t, err)
			require.Contains(t, string(result), "verification mismatch")
		})
	}
}

func TestNativeImporterSeekFailuresAndEOF(t *testing.T) {
	nativeImporterTools(t)
	library := os.Getenv("FAST_SANDBOX_TEST_SEEK_LIBRARY")
	require.NotEmpty(t, library, "path to importer-seek-test.so")
	for _, mode := range []string{"unsupported", "notsup", "interrupted", "error"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			source := filepath.Join(dir, "source.raw")
			file, err := os.Create(source)
			require.NoError(t, err)
			_, err = file.WriteAt(bytes.Repeat([]byte{1}, 512), 8<<20)
			require.NoError(t, err)
			require.NoError(t, file.Close())
			sealed, output, err := importRaw(t, source, dir, "LD_PRELOAD="+library, "FSB_TEST_SEEK_DATA="+mode)
			if mode == "error" {
				require.Error(t, err)
				require.Contains(t, output, "failed to seek source data")
				require.NoFileExists(t, sealed)
				return
			}
			require.NoError(t, err, output)
			if mode == "unsupported" || mode == "notsup" {
				require.Contains(t, output, "scanned_bytes=8389120")
			}
			compareFiles(t, source, compressAndExport(t, sealed, dir))
		})
	}
	dir := t.TempDir()
	source := filepath.Join(dir, "empty.raw")
	require.NoError(t, os.WriteFile(source, nil, 0600))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	output, err := exec.CommandContext(ctx, "overlaybd-import-raw-test", "eof", source, "unused").CombinedOutput()
	require.Error(t, err)
	require.NoError(t, ctx.Err(), "EOF must fail instead of spinning")
	require.Contains(t, string(output), "failed to read source raw image")
}

func TestNativeOfflineSnapfilesFormat(t *testing.T) {
	nativeImporterTools(t)
	dir := t.TempDir()
	input := filepath.Join(dir, "input")
	require.NoError(t, os.Mkdir(input, 0755))
	files := map[string][]byte{
		"vmstate.bin":   []byte("opaque-vmstate"),
		"manifest.json": []byte(`{"platform":{"checkpoint":{"sandboxUID":"owner"}}}`),
		"vault.json":    []byte(`{"opaque":"vault-state"}`),
		"policy.json":   []byte(`{"opaque":"policy-state"}`),
	}
	for name, data := range files {
		mode := os.FileMode(0600)
		if name == "vmstate.bin" {
			mode = 0640
		}
		require.NoError(t, os.WriteFile(filepath.Join(input, name), data, mode))
	}
	memory, err := os.OpenFile(filepath.Join(input, "memfile"), os.O_CREATE|os.O_RDWR, 0640)
	require.NoError(t, err)
	require.NoError(t, memory.Truncate(8<<30))
	block := make([]byte, 1<<20)
	_, err = rand.Read(block)
	require.NoError(t, err)
	for i := range 136 {
		_, err = memory.WriteAt(block, int64(i)<<20)
		require.NoError(t, err)
	}
	_, err = memory.WriteAt([]byte("last-sector"), (8<<30)-512)
	require.NoError(t, err)
	require.NoError(t, memory.Close())
	raw := filepath.Join(dir, "snapfiles.ext4")
	image, err := os.Create(raw)
	require.NoError(t, err)
	require.NoError(t, image.Truncate(9<<30))
	require.NoError(t, image.Close())
	started := time.Now()
	runNative(t, "mke2fs", "-t", "ext4", "-F", "-q", "-O", "^has_journal", "-E", "nodiscard,root_owner=0:0", "-m", "0", "-i", "4194304", "-d", input, raw)
	t.Logf("offline ext4 capture: %s", time.Since(started))
	started = time.Now()
	sealed, output, err := importRaw(t, raw, dir)
	require.NoError(t, err, output)
	t.Logf("raw import and verification: %s; %s", time.Since(started), strings.TrimSpace(output))
	restored := compressAndExport(t, sealed, dir)
	compareFiles(t, raw, restored)
	runNative(t, "e2fsck", "-fn", restored)
	for name, data := range files {
		out := filepath.Join(dir, "dump-"+name)
		runNative(t, "debugfs", "-R", fmt.Sprintf("dump /%s %s", name, out), restored)
		got, err := os.ReadFile(out)
		require.NoError(t, err)
		require.Equal(t, data, got)
		stat := runNative(t, "debugfs", "-R", "stat /"+name, restored)
		mode := "0600"
		if name == "vmstate.bin" {
			mode = "0640"
		}
		require.Contains(t, stat, "Mode:  "+mode)
		require.Regexp(t, fmt.Sprintf(`User:\s+%d\s+Group:\s+%d`, os.Getuid(), os.Getgid()), stat)
	}
	stat := runNative(t, "debugfs", "-R", "stat /memfile", restored)
	require.Contains(t, stat, "Size: 8589934592")
	require.Contains(t, stat, "Mode:  0640")
	match := regexp.MustCompile(`Blockcount:\s+(\d+)`).FindStringSubmatch(stat)
	require.Len(t, match, 2)
	blocks, err := strconv.ParseInt(match[1], 10, 64)
	require.NoError(t, err)
	require.Less(t, blocks*512, int64(140<<20), "memory holes must stay sparse inside ext4")
	out := filepath.Join(dir, "dump-memory")
	runNative(t, "debugfs", "-R", "dump /memfile "+out, restored)
	compareFiles(t, filepath.Join(input, "memfile"), out)
}

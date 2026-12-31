package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/opencontainers/go-digest"
	oci "github.com/opencontainers/image-spec/specs-go/v1"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"fast-sandbox/internal/artifacts"
	"fast-sandbox/internal/ocitemplate"
)

func TestPatchSnapfilesMemfilePreservesParentHolesAndAppliesZeroDirtyPages(t *testing.T) {
	dir := t.TempDir()
	const page = int64(4096)
	const total = 4 * page

	parentPath := filepath.Join(dir, "memfile")
	require.NoError(t, os.WriteFile(parentPath, bytes.Repeat([]byte{0xfe}, int(total)), 0o600))

	diffPath := filepath.Join(dir, "memory.snap")
	diffFile, err := os.Create(diffPath)
	require.NoError(t, err)
	require.NoError(t, diffFile.Truncate(total))
	// [page, 2*page): allocated all-zero dirty page -> must overwrite 0xfe with 0x00.
	_, err = diffFile.WriteAt(make([]byte, page), page)
	require.NoError(t, err)
	// [3*page, 4*page): allocated non-zero dirty page -> must overwrite 0xfe with 0x77.
	_, err = diffFile.WriteAt(bytes.Repeat([]byte{0x77}, int(page)), 3*page)
	require.NoError(t, err)
	require.NoError(t, diffFile.Close())

	extents := [][2]int64{{page, 2 * page}, {3 * page, 4 * page}}
	fakeSeek := fakeExtentSeek(extents)

	require.NoError(t, patchSnapfilesMemfileWithSeek(diffPath, parentPath, fakeSeek))

	patched, err := os.ReadFile(parentPath)
	require.NoError(t, err)
	require.Len(t, patched, int(total))
	require.Equal(t, bytes.Repeat([]byte{0xfe}, int(page)), patched[0:page], "hole [0, page) must keep parent bytes")
	require.Equal(t, make([]byte, page), patched[page:2*page], "zeroed dirty page must overwrite parent with zeros")
	require.Equal(t, bytes.Repeat([]byte{0xfe}, int(page)), patched[2*page:3*page], "hole [2*page, 3*page) must keep parent bytes")
	require.Equal(t, bytes.Repeat([]byte{0x77}, int(page)), patched[3*page:4*page], "dirty page must overwrite parent with new bytes")

	// Mismatched logical size must be rejected before writing.
	shortParent := filepath.Join(dir, "short-memfile")
	require.NoError(t, os.WriteFile(shortParent, make([]byte, total-page), 0o600))
	require.ErrorContains(t, patchSnapfilesMemfileWithSeek(diffPath, shortParent, fakeSeek), "does not match diff snapshot size")

	// Filesystem seek errors must fail rather than leaving a silently unpatched memfile.
	require.ErrorIs(t, patchSnapfilesMemfileWithSeek(diffPath, parentPath, func(int, int64, int) (int64, error) {
		return 0, unix.EINVAL
	}), unix.EINVAL)
}

func fakeExtentSeek(extents [][2]int64) func(int, int64, int) (int64, error) {
	return func(_ int, offset int64, whence int) (int64, error) {
		switch whence {
		case unix.SEEK_DATA:
			for _, ext := range extents {
				if offset < ext[1] {
					if offset < ext[0] {
						return ext[0], nil
					}
					return offset, nil
				}
			}
			return 0, unix.ENXIO
		case unix.SEEK_HOLE:
			for _, ext := range extents {
				if offset >= ext[0] && offset < ext[1] {
					return ext[1], nil
				}
			}
			return offset, nil
		default:
			return 0, unix.EINVAL
		}
	}
}

func TestPatchSnapfilesMemfilePunchesHolesForZeroRuns(t *testing.T) {
	dir := t.TempDir()
	const page = int64(memfilePageBytes)
	const total = 64 * page

	parentPath := filepath.Join(dir, "memfile")
	parentFile, err := os.OpenFile(parentPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	require.NoError(t, err)
	_, err = parentFile.Write(bytes.Repeat([]byte{0xfe}, int(total)))
	require.NoError(t, err)
	require.NoError(t, parentFile.Sync())
	var beforeStat unix.Stat_t
	require.NoError(t, unix.Fstat(int(parentFile.Fd()), &beforeStat))
	require.NoError(t, parentFile.Close())

	// Build a Diff snapshot with:
	//   [0, 8):   SEEK_HOLE -> preserve 0xfe
	//   [8, 40):  SEEK_DATA all-zero (32 pages) -> punch hole
	//   [40, 48): SEEK_DATA 0x55 -> overwrite
	//   [48, 56): SEEK_HOLE -> preserve 0xfe
	//   [56, 64): SEEK_DATA mixed: [56, 58) 0x66, [58, 62) zero (punch), [62, 64) 0x77
	diffPath := filepath.Join(dir, "memory.snap")
	diffFile, err := os.Create(diffPath)
	require.NoError(t, err)
	require.NoError(t, diffFile.Truncate(total))
	_, err = diffFile.WriteAt(make([]byte, 32*page), 8*page)
	require.NoError(t, err)
	_, err = diffFile.WriteAt(bytes.Repeat([]byte{0x55}, int(8*page)), 40*page)
	require.NoError(t, err)
	_, err = diffFile.WriteAt(bytes.Repeat([]byte{0x66}, int(2*page)), 56*page)
	require.NoError(t, err)
	_, err = diffFile.WriteAt(make([]byte, 4*page), 58*page)
	require.NoError(t, err)
	_, err = diffFile.WriteAt(bytes.Repeat([]byte{0x77}, int(2*page)), 62*page)
	require.NoError(t, err)
	require.NoError(t, diffFile.Close())

	extents := [][2]int64{{8 * page, 48 * page}, {56 * page, 64 * page}}
	require.NoError(t, patchSnapfilesMemfileWithSeek(diffPath, parentPath, fakeExtentSeek(extents)))

	patched, err := os.ReadFile(parentPath)
	require.NoError(t, err)
	require.Len(t, patched, int(total))
	require.Equal(t, bytes.Repeat([]byte{0xfe}, int(8*page)), patched[0:8*page])
	require.Equal(t, make([]byte, 32*page), patched[8*page:40*page])
	require.Equal(t, bytes.Repeat([]byte{0x55}, int(8*page)), patched[40*page:48*page])
	require.Equal(t, bytes.Repeat([]byte{0xfe}, int(8*page)), patched[48*page:56*page])
	require.Equal(t, bytes.Repeat([]byte{0x66}, int(2*page)), patched[56*page:58*page])
	require.Equal(t, make([]byte, 4*page), patched[58*page:62*page])
	require.Equal(t, bytes.Repeat([]byte{0x77}, int(2*page)), patched[62*page:64*page])

	// Verify hole punching took effect when the test filesystem supports 4 KiB FALLOC_FL_PUNCH_HOLE.
	probePath := filepath.Join(dir, "punch-probe")
	require.NoError(t, os.WriteFile(probePath, bytes.Repeat([]byte{0xaa}, int(page)), 0o600))
	probeFile, err := os.OpenFile(probePath, os.O_RDWR, 0)
	require.NoError(t, err)
	probeErr := punchHoleFD(int(probeFile.Fd()), 0, page)
	var probeHole int64 = -1
	if probeErr == nil {
		probeHole, _ = unix.Seek(int(probeFile.Fd()), 0, unix.SEEK_HOLE)
	}
	require.NoError(t, probeFile.Close())
	if probeErr != nil || probeHole != 0 {
		t.Logf("test filesystem does not expose 4 KiB FALLOC_FL_PUNCH_HOLE (err=%v hole=%d); skipping extent/block assertions", probeErr, probeHole)
		return
	}

	checkFile, err := os.OpenFile(parentPath, os.O_RDWR, 0)
	require.NoError(t, err)
	defer checkFile.Close()
	require.NoError(t, checkFile.Sync())
	var afterStat unix.Stat_t
	require.NoError(t, unix.Fstat(int(checkFile.Fd()), &afterStat))
	require.Equal(t, total, afterStat.Size, "FALLOC_FL_KEEP_SIZE must preserve logical size")
	require.Less(t, afterStat.Blocks, beforeStat.Blocks, "punched zero runs must release allocated blocks")

	holeOff, err := unix.Seek(int(checkFile.Fd()), 8*page, unix.SEEK_HOLE)
	require.NoError(t, err)
	require.Equal(t, 8*page, holeOff, "punched [8, 40) run must be visible to SEEK_HOLE")
	nextData, err := unix.Seek(int(checkFile.Fd()), 8*page, unix.SEEK_DATA)
	require.NoError(t, err)
	require.Equal(t, 40*page, nextData, "next data after punched [8, 40) run must start at page 40")

	holeOff, err = unix.Seek(int(checkFile.Fd()), 58*page, unix.SEEK_HOLE)
	require.NoError(t, err)
	require.Equal(t, 58*page, holeOff, "punched [58, 62) run must be visible to SEEK_HOLE")
	nextData, err = unix.Seek(int(checkFile.Fd()), 58*page, unix.SEEK_DATA)
	require.NoError(t, err)
	require.Equal(t, 62*page, nextData, "next data after punched [58, 62) run must start at page 62")
}

func TestPatchSnapfilesMemfileCoalescesZeroRunsAndHandlesUnalignedEdges(t *testing.T) {
	type punchCall struct {
		offset int64
		length int64
	}
	const page = int64(memfilePageBytes)

	t.Run("coalesces_across_chunk_boundaries", func(t *testing.T) {
		dir := t.TempDir()
		// 8 MiB + 16 KiB crosses two 4 MiB patch buffer chunks inside one SEEK_DATA extent.
		total := int64(2*memfilePatchBufferSize) + 4*page
		parentPath := filepath.Join(dir, "memfile")
		require.NoError(t, os.WriteFile(parentPath, bytes.Repeat([]byte{0xfe}, int(total)), 0o600))

		diffPath := filepath.Join(dir, "memory.snap")
		diffData := make([]byte, total)
		copy(diffData[0:page], bytes.Repeat([]byte{0x11}, int(page)))
		// [page, total-2*page) stays all-zero across two 4 MiB chunk boundaries (8 MiB + 4 KiB).
		copy(diffData[total-2*page:total-page], bytes.Repeat([]byte{0x22}, int(page)))
		// [total-page, total) stays all-zero (trailing single page).
		require.NoError(t, os.WriteFile(diffPath, diffData, 0o600))

		var punches []punchCall
		recordPunch := func(fd int, offset, length int64) error {
			punches = append(punches, punchCall{offset: offset, length: length})
			err := punchHoleFD(fd, offset, length)
			if errors.Is(err, unix.EOPNOTSUPP) || errors.Is(err, unix.ENOSYS) {
				_, werr := unix.Pwrite(fd, make([]byte, length), offset)
				return werr
			}
			return err
		}

		require.NoError(t, patchSnapfilesMemfileWithHooks(diffPath, parentPath, fakeExtentSeek([][2]int64{{0, total}}), recordPunch))
		require.Equal(t, []punchCall{
			{offset: page, length: total - 3*page},
			{offset: total - page, length: page},
		}, punches)

		got, err := os.ReadFile(parentPath)
		require.NoError(t, err)
		require.Equal(t, diffData, got)
	})

	t.Run("unaligned_head_and_tail_write_instead_of_punch", func(t *testing.T) {
		dir := t.TempDir()
		total := 4 * page
		parentPath := filepath.Join(dir, "memfile")
		require.NoError(t, os.WriteFile(parentPath, bytes.Repeat([]byte{0xfe}, int(total)), 0o600))

		diffPath := filepath.Join(dir, "memory.snap")
		require.NoError(t, os.WriteFile(diffPath, make([]byte, total), 0o600))

		var punches []punchCall
		recordPunch := func(fd int, offset, length int64) error {
			punches = append(punches, punchCall{offset: offset, length: length})
			err := punchHoleFD(fd, offset, length)
			if errors.Is(err, unix.EOPNOTSUPP) || errors.Is(err, unix.ENOSYS) {
				_, werr := unix.Pwrite(fd, make([]byte, length), offset)
				return werr
			}
			return err
		}

		// [100, 2*page+808): unaligned head [100, page), aligned full page [page, 2*page), unaligned tail [2*page, 2*page+808).
		const extStart = int64(100)
		const extEnd = 2*page + 808
		require.NoError(t, patchSnapfilesMemfileWithHooks(diffPath, parentPath, fakeExtentSeek([][2]int64{{extStart, extEnd}}), recordPunch))
		require.Equal(t, []punchCall{{offset: page, length: page}}, punches)

		got, err := os.ReadFile(parentPath)
		require.NoError(t, err)
		require.Equal(t, bytes.Repeat([]byte{0xfe}, int(extStart)), got[:extStart])
		require.Equal(t, make([]byte, int(extEnd-extStart)), got[extStart:extEnd])
		require.Equal(t, bytes.Repeat([]byte{0xfe}, int(total-extEnd)), got[extEnd:])
	})

	t.Run("sub_page_extent_never_punches", func(t *testing.T) {
		dir := t.TempDir()
		total := page
		parentPath := filepath.Join(dir, "memfile")
		require.NoError(t, os.WriteFile(parentPath, bytes.Repeat([]byte{0xfe}, int(total)), 0o600))

		diffPath := filepath.Join(dir, "memory.snap")
		require.NoError(t, os.WriteFile(diffPath, make([]byte, total), 0o600))

		var punches []punchCall
		recordPunch := func(_ int, offset, length int64) error {
			punches = append(punches, punchCall{offset: offset, length: length})
			return nil
		}

		require.NoError(t, patchSnapfilesMemfileWithHooks(diffPath, parentPath, fakeExtentSeek([][2]int64{{100, 200}}), recordPunch))
		require.Empty(t, punches)

		got, err := os.ReadFile(parentPath)
		require.NoError(t, err)
		require.Equal(t, bytes.Repeat([]byte{0xfe}, 100), got[:100])
		require.Equal(t, make([]byte, 100), got[100:200])
		require.Equal(t, bytes.Repeat([]byte{0xfe}, int(total-200)), got[200:])
	})
}

func TestPatchSnapfilesMemfilePunchHoleFallbackAndErrors(t *testing.T) {
	const page = int64(memfilePageBytes)

	for _, tc := range []struct {
		name           string
		punchErr       error
		wantErr        error
		wantPunchCalls int
	}{
		{name: "fallback_EOPNOTSUPP", punchErr: unix.EOPNOTSUPP, wantPunchCalls: 1},
		{name: "fallback_ENOSYS", punchErr: unix.ENOSYS, wantPunchCalls: 1},
		{name: "fail_closed_EIO", punchErr: unix.EIO, wantErr: unix.EIO, wantPunchCalls: 1},
		{name: "fail_closed_ENOSPC", punchErr: unix.ENOSPC, wantErr: unix.ENOSPC, wantPunchCalls: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			// Exceed memfileZeroWriteChunk (1 MiB) on the first zero run to also exercise
			// multi-chunk fallback zero writing, followed by a second zero run to verify
			// punchUnsupported disables redundant fallocate calls.
			const firstZeroLen = memfileZeroWriteChunk + 2*page
			total := page + firstZeroLen + page + 2*page + page

			parentPath := filepath.Join(dir, "memfile")
			require.NoError(t, os.WriteFile(parentPath, bytes.Repeat([]byte{0xfe}, int(total)), 0o600))

			diffPath := filepath.Join(dir, "memory.snap")
			diffFile, err := os.Create(diffPath)
			require.NoError(t, err)
			require.NoError(t, diffFile.Truncate(total))
			nonZeroOff := page + firstZeroLen
			_, err = diffFile.WriteAt(bytes.Repeat([]byte{0x88}, int(page)), nonZeroOff)
			require.NoError(t, err)
			require.NoError(t, diffFile.Close())

			// [0, page): SEEK_HOLE -> keep 0xfe
			// [page, total-page): SEEK_DATA -> zero run 1, 0x88 page, zero run 2
			// [total-page, total): SEEK_HOLE -> keep 0xfe
			extents := [][2]int64{{page, total - page}}
			punchCalls := 0
			fakePunch := func(int, int64, int64) error {
				punchCalls++
				return tc.punchErr
			}

			err = patchSnapfilesMemfileWithHooks(diffPath, parentPath, fakeExtentSeek(extents), fakePunch)
			require.Equal(t, tc.wantPunchCalls, punchCalls)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)

			got, err := os.ReadFile(parentPath)
			require.NoError(t, err)
			require.Equal(t, bytes.Repeat([]byte{0xfe}, int(page)), got[:page])
			require.Equal(t, make([]byte, firstZeroLen), got[page:nonZeroOff])
			require.Equal(t, bytes.Repeat([]byte{0x88}, int(page)), got[nonZeroOff:nonZeroOff+page])
			require.Equal(t, make([]byte, int(2*page)), got[nonZeroOff+page:total-page])
			require.Equal(t, bytes.Repeat([]byte{0xfe}, int(page)), got[total-page:])
		})
	}
}

func TestCopySparseMemfileAndSubsequentDiffTransitions(t *testing.T) {
	dir := t.TempDir()
	const page = int64(4096)
	const total = 4 * page

	// Full snapshot layout across 4 pages:
	//   page 0: sparse hole (0x00)          -- Diff leaves untouched -> must stay 0x00
	//   page 1: allocated all-zero (0x00)   -- Diff writes 0x99      -> must become 0x99
	//   page 2: non-zero (0x33)             -- Diff writes 0x00      -> must become 0x00
	//   page 3: non-zero (0x44)             -- Diff leaves untouched -> must stay 0x44
	fullSrc := filepath.Join(dir, "full-memory.snap")
	fullFile, err := os.Create(fullSrc)
	require.NoError(t, err)
	require.NoError(t, fullFile.Truncate(total))
	_, err = fullFile.WriteAt(make([]byte, page), page)
	require.NoError(t, err)
	_, err = fullFile.WriteAt(bytes.Repeat([]byte{0x33}, int(page)), 2*page)
	require.NoError(t, err)
	_, err = fullFile.WriteAt(bytes.Repeat([]byte{0x44}, int(page)), 3*page)
	require.NoError(t, err)
	require.NoError(t, fullFile.Close())

	memfilePath := filepath.Join(dir, "memfile")
	require.NoError(t, copySparseMemfileWithSeek(fullSrc, memfilePath, 0o640, unix.Seek))

	// Also verify EINVAL fallback produces identical base contents.
	fallbackPath := filepath.Join(dir, "memfile-fallback")
	require.NoError(t, copySparseMemfileWithSeek(fullSrc, fallbackPath, 0o640, func(int, int64, int) (int64, error) {
		return 0, unix.EINVAL
	}))
	baseBytes, err := os.ReadFile(memfilePath)
	require.NoError(t, err)
	fallbackBytes, err := os.ReadFile(fallbackPath)
	require.NoError(t, err)
	require.Equal(t, baseBytes, fallbackBytes)

	// Apply a subsequent Diff snapshot onto the sparse Full base memfile.
	diffSrc := filepath.Join(dir, "diff-memory.snap")
	diffFile, err := os.Create(diffSrc)
	require.NoError(t, err)
	require.NoError(t, diffFile.Truncate(total))
	_, err = diffFile.WriteAt(bytes.Repeat([]byte{0x99}, int(page)), page)
	require.NoError(t, err)
	_, err = diffFile.WriteAt(make([]byte, page), 2*page)
	require.NoError(t, err)
	require.NoError(t, diffFile.Close())

	diffExtents := [][2]int64{{page, 3 * page}}
	require.NoError(t, patchSnapfilesMemfileWithSeek(diffSrc, memfilePath, fakeExtentSeek(diffExtents)))

	finalBytes, err := os.ReadFile(memfilePath)
	require.NoError(t, err)
	require.Len(t, finalBytes, int(total))
	require.Equal(t, make([]byte, page), finalBytes[0:page], "hole -> hole stays 0x00")
	require.Equal(t, bytes.Repeat([]byte{0x99}, int(page)), finalBytes[page:2*page], "sparse zero -> non-zero dirty page")
	require.Equal(t, make([]byte, page), finalBytes[2*page:3*page], "non-zero -> zeroed dirty page")
	require.Equal(t, bytes.Repeat([]byte{0x44}, int(page)), finalBytes[3*page:4*page], "non-zero -> untouched hole keeps parent")
}

func TestPackCapturedBundleIncrementalSnapfilesEndToEnd(t *testing.T) {
	for _, isCheckpoint := range []bool{true, false} {
		name := "live-template"
		if isCheckpoint {
			name = "checkpoint"
		}
		t.Run(name, func(t *testing.T) {
			previous := global
			t.Cleanup(func() { global = previous })

			root := t.TempDir()
			squashTestStubs(t, root)
			createStub := filepath.Join(root, "overlaybd-create")
			require.NoError(t, os.WriteFile(createStub, []byte("#!/bin/sh\nset -eu\n[ \"$1\" = \"--hybrid\" ]\nprintf 'data' > \"$2\"\nprintf 'index' > \"$3\"\n"), 0o755))
			global.overlaybdCreate = createStub
			global.overlaybdCommit = filepath.Join(root, "overlaybd-commit")
			global.overlaybdMerge = filepath.Join(root, "overlaybd-merge")
			global.overlaybdServiceConfig = filepath.Join(root, "overlaybd.json")
			global.stateDir = filepath.Join(root, "state")
			global.blobCacheDir = filepath.Join(root, "blobs")
			global.buildWorkDir = filepath.Join(root, "work")
			global.buildOutputDir = filepath.Join(root, "output")

			// Simulated mounted parent snapfiles directory backing the hybrid upper.
			parentBacking := filepath.Join(root, "parent-snapfiles-fs")
			require.NoError(t, os.MkdirAll(parentBacking, 0o750))
			stubFakeMountBarriers(t)
			require.NoError(t, os.WriteFile(filepath.Join(parentBacking, inDiskMemfile), bytes.Repeat([]byte{0xfe}, 1<<20), 0o600))
			require.NoError(t, os.WriteFile(filepath.Join(parentBacking, inDiskVMState), []byte("old-vmstate"), 0o600))
			require.NoError(t, os.WriteFile(filepath.Join(parentBacking, inDiskManifest), []byte("{}"), 0o600))
			require.NoError(t, os.WriteFile(filepath.Join(parentBacking, inDiskPolicy), []byte(`{"stale":true}`), 0o600))

			bin := filepath.Join(root, "bin")
			require.NoError(t, os.MkdirAll(bin, 0o750))
			require.NoError(t, os.WriteFile(filepath.Join(bin, "mkfs.ext4"), []byte("#!/bin/sh\necho 'mkfs.ext4 must not run on incremental snapfiles' >&2\nexit 1\n"), 0o755))
			// mountReadWrite invokes: mount -t ext4 -o rw,nodev,nosuid <dev> <mountpoint> ($6).
			mountScript := "#!/bin/sh\nset -eu\nrmdir \"$6\"\nln -s " + parentBacking + " \"$6\"\n"
			require.NoError(t, os.WriteFile(filepath.Join(bin, "mount"), []byte(mountScript), 0o755))
			require.NoError(t, os.WriteFile(filepath.Join(bin, "umount"), []byte("#!/bin/sh\nset -eu\nrm \"$1\"\n"), 0o755))
			require.NoError(t, os.WriteFile(filepath.Join(bin, "sync"), []byte("#!/bin/sh\nexit 0\n"), 0o755))
			t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))

			shortDir, err := os.MkdirTemp("", "fsb-u-")
			require.NoError(t, err)
			t.Cleanup(func() { _ = os.RemoveAll(shortDir) })
			sockPath := filepath.Join(shortDir, "s.sock")
			global.ublkdSocket = sockPath
			var observedSnapConfig string
			var activeDevices []ublkdDevice
			listener := startUnixHTTPServer(t, sockPath, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v1/add":
					var body struct {
						Config string `json:"config"`
					}
					_ = json.NewDecoder(r.Body).Decode(&body)
					rawCfg, err := os.ReadFile(body.Config)
					require.NoError(t, err)
					observedSnapConfig = string(rawCfg)
					dev := ublkdDevice{DevID: 7, Dev: "/dev/ublkb7", Config: body.Config}
					activeDevices = append(activeDevices, dev)
					_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "dev_id": dev.DevID, "dev": dev.Dev})
				case "/v1/list":
					_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "devices": activeDevices})
				case "/v1/del", "/v1/release":
					activeDevices = nil
					_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
				default:
					http.Error(w, "unexpected path", http.StatusInternalServerError)
				}
			}))
			defer listener.Close()

			bundle := filepath.Join(root, "bundle")
			require.NoError(t, os.MkdirAll(bundle, 0o750))
			vmManifest := testVMManifest()
			vaultBytes := []byte(`{"vault":"updated"}`)
			require.NoError(t, os.WriteFile(filepath.Join(bundle, inDiskVault), vaultBytes, 0o600))
			vmManifest.Platform = &artifacts.VMPlatform{
				StateFiles: map[string]artifacts.ManifestFile{
					inDiskVault: {SHA256: digest.FromBytes(vaultBytes).Encoded(), SizeBytes: int64(len(vaultBytes))},
				},
			}
			if isCheckpoint {
				vmManifest.Platform.Checkpoint = &artifacts.CheckpointOwner{SandboxUID: "sb-1", Namespace: "ns-1"}
			}
			rawManifest, err := json.Marshal(vmManifest)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(bundle, inDiskManifest), rawManifest, 0o600))
			require.NoError(t, os.WriteFile(filepath.Join(bundle, "vmstate.snap"), []byte("new-vmstate-bytes"), 0o600))

			// Create a 1 MiB sparse diff memory.snap with one dirty page at offset 8192.
			diffSnap, err := os.Create(filepath.Join(bundle, packMemorySnapshotName))
			require.NoError(t, err)
			require.NoError(t, diffSnap.Truncate(1<<20))
			_, err = diffSnap.WriteAt(bytes.Repeat([]byte{0x42}, 4096), 8192)
			require.NoError(t, err)
			require.NoError(t, diffSnap.Close())

			rootfsBase := oci.Descriptor{MediaType: ocitemplate.OverlayBDLayerMediaType, Digest: digest.FromString("rootfs-base"), Size: 512}
			upper := ocitemplate.RootfsUpper{
				Repository:       "r.example/templates/rootfs",
				VirtualSizeBytes: 1 << 20,
				BaseLayers:       1,
				Lowers:           []oci.Descriptor{rootfsBase},
			}
			rawUpper, err := json.Marshal(upper)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(bundle, ocitemplate.RootfsUpperName), rawUpper, 0o600))
			for _, f := range []string{ocitemplate.UpperDataName, ocitemplate.UpperIndexName} {
				require.NoError(t, os.WriteFile(filepath.Join(bundle, f), []byte("rootfs-upper"), 0o600))
			}

			snapBase := oci.Descriptor{MediaType: ocitemplate.OverlayBDLayerMediaType, Digest: digest.FromString("snapfiles-base"), Size: 1024}
			snapParent := ocitemplate.SnapfilesParent{
				Repository:       "r.example/templates/snapfiles",
				VirtualSizeBytes: 2 << 30,
				BaseLayers:       1,
				Lowers:           []oci.Descriptor{snapBase},
			}
			rawSnapParent, err := json.Marshal(snapParent)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(bundle, ocitemplate.SnapfilesParentName), rawSnapParent, 0o600))

			require.NoError(t, packCapturedBundle(context.Background(), bundle, "inc:out", defaultMaxRootfsLayers, defaultSquashLayers, false))
			require.Empty(t, activeDevices, "ublkd snapfiles device must be detached")
			require.Contains(t, observedSnapConfig, `"vsize": 2`, "hybrid upper must match parent virtual GiB")
			require.Contains(t, observedSnapConfig, snapBase.Digest.String())

			// Check in-place snapfiles filesystem mutations.
			patchedMem, err := os.ReadFile(filepath.Join(parentBacking, inDiskMemfile))
			require.NoError(t, err)
			require.Equal(t, bytes.Repeat([]byte{0x42}, 4096), patchedMem[8192:12288])
			// If host/container filesystem preserved the leading 8 KiB sparse hole, parent 0xfe survived.
			if bytes.Equal(patchedMem[:4096], bytes.Repeat([]byte{0xfe}, 4096)) {
				require.Equal(t, bytes.Repeat([]byte{0xfe}, 8192), patchedMem[:8192])
			}
			gotVMState, err := os.ReadFile(filepath.Join(parentBacking, inDiskVMState))
			require.NoError(t, err)
			require.Equal(t, "new-vmstate-bytes", string(gotVMState))
			gotVault, err := os.ReadFile(filepath.Join(parentBacking, inDiskVault))
			require.NoError(t, err)
			require.Equal(t, string(vaultBytes), string(gotVault))
			require.NoFileExists(t, filepath.Join(parentBacking, inDiskPolicy), "stale optional state file must be deleted")

			// Check published OCI artifact layout, snapfiles layer chain, base annotation, and remote-sources.json.
			published := filepath.Join(global.buildOutputDir, "inc_out")
			rawIdx, err := os.ReadFile(filepath.Join(published, "manifest", "index.json"))
			require.NoError(t, err)
			var idx layoutIndex
			require.NoError(t, json.Unmarshal(rawIdx, &idx))
			require.Len(t, idx.Images, 2)

			rawSnapManifest, err := os.ReadFile(filepath.Join(published, "manifest", idx.Images[1].ManifestFile))
			require.NoError(t, err)
			var snapManifest ocispec.Manifest
			require.NoError(t, json.Unmarshal(rawSnapManifest, &snapManifest))
			require.Len(t, snapManifest.Layers, 2)
			require.Equal(t, snapBase, snapManifest.Layers[0])
			require.Equal(t, "1", snapManifest.Annotations[ocitemplate.AnnotationSnapfilesBaseLayers])

			rawSources, err := os.ReadFile(filepath.Join(published, ocitemplate.RemoteSourcesName))
			require.NoError(t, err)
			var sources map[string]string
			require.NoError(t, json.Unmarshal(rawSources, &sources))
			require.Equal(t, "r.example/templates/rootfs", sources[rootfsBase.Digest.String()])
			require.Equal(t, "r.example/templates/snapfiles", sources[snapBase.Digest.String()])
		})
	}
}

func TestSquashSnapfilesTailPreservesBaseLayers(t *testing.T) {
	previous, previousSpace := global, squashAvailableBytes
	t.Cleanup(func() { global = previous; squashAvailableBytes = previousSpace })
	squashAvailableBytes = func(string) (int64, error) { return math.MaxInt64, nil }
	dir := t.TempDir()
	squashTestStubs(t, dir)
	global.overlaybdCommit = filepath.Join(dir, "overlaybd-commit")
	global.overlaybdMerge = filepath.Join(dir, "overlaybd-merge")
	global.overlaybdServiceConfig = filepath.Join(t.TempDir(), "overlaybd.json")

	base := ocispec.Descriptor{MediaType: ocitemplate.OverlayBDLayerMediaType, Digest: digest.FromString("snap-base"), Size: 4}
	d1 := ocispec.Descriptor{MediaType: ocitemplate.OverlayBDLayerMediaType, Digest: digest.FromString("snap-d1"), Size: 4}
	d2 := ocispec.Descriptor{MediaType: ocitemplate.OverlayBDLayerMediaType, Digest: digest.FromString("snap-d2"), Size: 4}
	d3 := ocispec.Descriptor{MediaType: ocitemplate.OverlayBDLayerMediaType, Digest: digest.FromString("snap-d3"), Size: 4}
	layers := []ocispec.Descriptor{base, d1, d2, d3}

	layout, _, err := createStagedArtifactLayout(t.TempDir(), "snap-squash")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(layout.blobDir(), 0o750))
	for _, l := range layers {
		require.NoError(t, os.WriteFile(layout.blobPath(l.Digest), []byte("data"), 0o600))
	}
	parent := &ocitemplate.SnapfilesParent{
		Repository:       "127.0.0.1:1/snapfiles",
		VirtualSizeBytes: 2 << 30,
		Lowers:           []ocispec.Descriptor{base, d1, d2},
		BaseLayers:       1,
	}
	got, err := squashSnapfilesTail(context.Background(), layout, layers, parent, 4, 3)
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.Equal(t, base, got[0], "template snapfiles base layer must stay untouched")
}

func TestPruneSharedSnapfilesEvictsUnreferencedCheckpointsImmediately(t *testing.T) {
	origDeviceBytes := snapfilesDeviceBytes
	snapfilesDeviceBytes = func(string) (int64, error) { return 2 << 30, nil }
	t.Cleanup(func() { snapfilesDeviceBytes = origDeviceBytes })

	client, adds, deletes := sharedSnapfilesFixture(t)
	ctx := context.Background()

	tplImage := resolvedImage{RepoBlobURL: "https://r.example/v2/team/tpl/blobs", Lowers: []lowerLayer{{Digest: "sha256:" + strings.Repeat("1", 64), Size: 4096}}}
	ckptImage := resolvedImage{RepoBlobURL: "https://r.example/v2/team/ckpt/blobs", Lowers: []lowerLayer{{Digest: "sha256:" + strings.Repeat("2", 64), Size: 4096}}}

	tplState := &sandboxState{
		SandboxID:        "sb-tpl",
		SnapfilesRef:     "r.example/team/tpl:v1",
		TemplateMetadata: json.RawMessage(`{"oci":{"rootfs":"r.example/team/tpl:v1"}}`),
	}
	ckptState := &sandboxState{
		SandboxID:        "sb-ckpt",
		SnapfilesRef:     "r.example/team/ckpt:v1",
		TemplateMetadata: json.RawMessage(`{"checkpoint":{"sandboxUID":"sb-ckpt","namespace":"ns-1"}}`),
	}
	for _, s := range []*sandboxState{tplState, ckptState} {
		home := global.sandboxHome(s.SandboxID)
		require.NoError(t, os.MkdirAll(home, 0o750))
		require.NoError(t, writeState(home, s))
	}

	require.NoError(t, acquireSharedSnapfiles(ctx, client, global.sandboxHome(tplState.SandboxID), tplState, tplImage, dockerConfig{}))
	require.NoError(t, acquireSharedSnapfiles(ctx, client, global.sandboxHome(ckptState.SandboxID), ckptState, ckptImage, dockerConfig{}))
	require.Equal(t, 2, *adds)
	require.Equal(t, int64(2<<30), tplState.SnapfilesVirtualSizeBytes)
	require.Equal(t, int64(2<<30), ckptState.SnapfilesVirtualSizeBytes)

	tplSharedDir := filepath.Dir(tplState.MountPoint)
	ckptSharedDir := filepath.Dir(ckptState.MountPoint)
	ckptCached, err := readSharedSnapfiles(ckptSharedDir)
	require.NoError(t, err)
	require.True(t, ckptCached.Checkpoint)

	// Drop leases on both sandboxes; warm-pool prune (all=false) must immediately
	// evict the instance-private checkpoint while keeping the template warm.
	for _, s := range []*sandboxState{tplState, ckptState} {
		s.SharedSnapfiles = ""
		require.NoError(t, writeState(global.sandboxHome(s.SandboxID), s))
	}
	require.NoError(t, pruneSharedSnapfiles(ctx, client, false))
	require.Equal(t, 1, *deletes, "only the unreferenced checkpoint snapfiles should be evicted")
	require.NoDirExists(t, ckptSharedDir)
	require.DirExists(t, tplSharedDir, "shared template snapfiles must remain in the warm pool")
}

func TestResolveSnapfilesBaseLayersAndDiffSwitch(t *testing.T) {
	layers := []lowerLayer{{Digest: "sha256:" + strings.Repeat("a", 64), Size: 4096}, {Digest: "sha256:" + strings.Repeat("b", 64), Size: 4096}}
	require.Equal(t, 1, resolveSnapfilesBaseLayers(resolvedImage{Lowers: layers, BaseLayers: 1}, nil))
	require.Equal(t, 2, resolveSnapfilesBaseLayers(resolvedImage{Lowers: layers}, json.RawMessage(`{"oci":{}}`)))
	require.Equal(t, 0, resolveSnapfilesBaseLayers(resolvedImage{Lowers: layers}, json.RawMessage(`{"checkpoint":{"sandboxUID":"sb","namespace":"ns"}}`)))

	t.Setenv(artifacts.DisableDiffMemorySnapshotEnv, "")
	require.True(t, diffMemorySnapshotEnabled())
	t.Setenv(artifacts.DisableDiffMemorySnapshotEnv, "on")
	require.False(t, diffMemorySnapshotEnabled())
	t.Setenv(artifacts.DisableDiffMemorySnapshotEnv, "invalid")
	require.True(t, diffMemorySnapshotEnabled())
}

func startUnixHTTPServer(t *testing.T, sockPath string, handler http.Handler) *httptest.Server {
	t.Helper()
	listener, err := net.Listen("unix", sockPath)
	require.NoError(t, err)
	srv := &httptest.Server{
		Listener: listener,
		Config:   &http.Server{Handler: handler},
	}
	srv.Start()
	return srv
}

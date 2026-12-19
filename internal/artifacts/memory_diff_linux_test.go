package artifacts

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

func TestApplyMemoryDiffPreservesHolesAndOverwritesZeroPages(t *testing.T) {
	const page = 4096
	dir := t.TempDir()
	if !SupportsMemoryDiffExtents(dir) {
		t.Skip("set TMPDIR to a disk filesystem supporting sparse memory snapshots")
	}
	base := filepath.Join(dir, "base")
	diff := filepath.Join(dir, "diff")
	original := bytes.Repeat([]byte{0xa5}, 4*page)
	if err := os.WriteFile(base, original, 0600); err != nil {
		t.Fatal(err)
	}
	f, err := os.Create(diff)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := f.Truncate(int64(len(original))); err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(make([]byte, page), page); err != nil {
		t.Fatal(err)
	}
	changed := bytes.Repeat([]byte{0x5a}, page)
	if _, err := f.WriteAt(changed, 3*page); err != nil {
		t.Fatal(err)
	}
	if err := ApplyMemoryDiff(base, diff); err != nil {
		t.Fatal(err)
	}
	clear(original[page : 2*page])
	copy(original[3*page:], changed)
	got, err := os.ReadFile(base)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, original) {
		t.Fatal("merged memory does not preserve holes and overwrite written pages")
	}
}

func TestMemoryDiffRejectsTmpfs(t *testing.T) {
	dir, err := os.MkdirTemp("/dev/shm", "memory-diff-test-")
	if err != nil {
		t.Skipf("no writable /dev/shm: %v", err)
	}
	defer os.RemoveAll(dir)
	var fs unix.Statfs_t
	if err := unix.Statfs(dir, &fs); err != nil || fs.Type != unix.TMPFS_MAGIC {
		t.Skip("/dev/shm is not tmpfs")
	}
	if SupportsMemoryDiffExtents(dir) {
		t.Error("tmpfs accepted as a memory Diff capture filesystem")
	}
	testVMSizedSparseMerge(t, dir, true)
}

func TestVMSizedMemoryDiffOnDisk(t *testing.T) {
	dir := t.TempDir()
	if !SupportsMemoryDiffExtents(dir) {
		t.Skip("set TMPDIR to a disk filesystem supporting sparse memory snapshots")
	}
	testVMSizedSparseMerge(t, dir, false)
}

func testVMSizedSparseMerge(t *testing.T, dir string, reject bool) {
	t.Helper()
	const size = 512 << 20
	page := os.Getpagesize()
	base, err := os.Create(filepath.Join(dir, "base"))
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()
	diff, err := os.Create(filepath.Join(dir, "diff"))
	if err != nil {
		t.Fatal(err)
	}
	defer diff.Close()
	for _, f := range []*os.File{base, diff} {
		if err := f.Truncate(size); err != nil {
			t.Fatal(err)
		}
	}
	// The first page is an untouched neighbor. Only the second page is
	// explicitly zeroed by the guest. Both were nonzero in the baseline.
	if _, err := base.WriteAt(bytes.Repeat([]byte{0x7f}, 2*page), 0); err != nil {
		t.Fatal(err)
	}
	if _, err := diff.WriteAt(make([]byte, page), int64(page)); err != nil {
		t.Fatal(err)
	}
	mergeErr := ApplyMemoryDiff(base.Name(), diff.Name())
	got := make([]byte, 2*page)
	if _, err := base.ReadAt(got, 0); err != nil {
		t.Fatal(err)
	}
	t.Logf("size=%d adjacent marker=0x%02x target=0x%02x mergeErr=%v", size, got[0], got[page], mergeErr)
	if (mergeErr != nil) != reject {
		t.Fatalf("unexpected merge result: %v", mergeErr)
	}
	want := bytes.Repeat([]byte{0x7f}, 2*page)
	if !reject {
		clear(want[page:])
	}
	if !bytes.Equal(got, want) {
		t.Fatal("incorrect neighbor or target page")
	}
}

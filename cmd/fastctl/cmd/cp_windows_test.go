package cmd

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/windows"
)

func missingSymlinkPrivilege(err error) bool {
	return errors.Is(err, windows.ERROR_PRIVILEGE_NOT_HELD)
}

func TestDownloadOwnerRightsRequireSameOwner(t *testing.T) {
	const acl = "D:P(A;;FR;;;S-1-3-4)"
	original, err := windows.SecurityDescriptorFromString("O:SY" + acl)
	require.NoError(t, err)
	same, err := windows.SecurityDescriptorFromString("O:SY" + acl)
	require.NoError(t, err)
	other, err := windows.SecurityDescriptorFromString("O:BA" + acl)
	require.NoError(t, err)
	missing, err := windows.SecurityDescriptorFromString(acl)
	require.NoError(t, err)

	require.NoError(t, checkDownloadOwner(original, same))
	require.ErrorContains(t, checkDownloadOwner(original, other), "owner")
	require.Error(t, checkDownloadOwner(original, missing))
	require.Error(t, checkDownloadOwner(missing, same))
}

func TestRejectEncryptedDownload(t *testing.T) {
	var attributes uint32 = windows.FILE_ATTRIBUTE_NORMAL
	var failure error
	query := func(_ windows.Handle, info *windows.ByHandleFileInformation) error {
		info.FileAttributes = attributes
		return failure
	}
	require.NoError(t, checkDownloadEncryption(0, query))
	attributes = windows.FILE_ATTRIBUTE_ENCRYPTED | windows.FILE_ATTRIBUTE_ARCHIVE
	require.ErrorContains(t, checkDownloadEncryption(0, query), "EFS")
	attributes = 0
	failure = windows.ERROR_ACCESS_DENIED
	require.ErrorIs(t, checkDownloadEncryption(0, query), failure)
}

func TestMissingSymlinkPrivilege(t *testing.T) {
	require.True(t, missingSymlinkPrivilege(&os.LinkError{Op: "symlink", Err: windows.ERROR_PRIVILEGE_NOT_HELD}))
	require.False(t, missingSymlinkPrivilege(&os.LinkError{Op: "symlink", Err: windows.ERROR_ACCESS_DENIED}))
	require.False(t, missingSymlinkPrivilege(nil))
}

func TestDownloadRejectsWindowsSymlinkInfo(t *testing.T) {
	// Exercise the same non-regular file guard even without permission to
	// create real Windows symlinks.
	links := fstest.MapFS{"link": {Mode: os.ModeSymlink, Data: []byte("target")}}
	info, err := links.Lstat("link")
	require.NoError(t, err)
	dir := t.TempDir()
	root, err := openDownloadRoot(dir)
	require.NoError(t, err)
	defer root.Close()
	stream := downloadReadHook(func() { t.Fatal("read payload for a symlink") })
	err = writeStagedDownload(stream, root, root, "staged", "link", info)
	require.ErrorContains(t, err, "non-regular")
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Empty(t, entries)
}

func TestDownloadWithoutWindowsDirectoryListing(t *testing.T) {
	dir := t.TempDir()
	user, err := windows.GetCurrentProcessToken().GetTokenUser()
	require.NoError(t, err)
	sid := user.User.Sid.String()
	// Deny only FILE_LIST_DIRECTORY on this directory. Its children inherit
	// the caller's normal file permissions.
	sd, err := windows.SecurityDescriptorFromString("D:P(D;;0x1;;;" + sid + ")(A;OICI;FA;;;" + sid + ")")
	require.NoError(t, err)
	acl, _, err := sd.DACL()
	require.NoError(t, err)
	require.NoError(t, windows.SetNamedSecurityInfo(dir, windows.SE_FILE_OBJECT,
		windows.DACL_SECURITY_INFORMATION|windows.PROTECTED_DACL_SECURITY_INFORMATION, nil, nil, acl, nil))
	defer func() {
		allow, err := windows.SecurityDescriptorFromString("D:P(A;OICI;FA;;;" + sid + ")")
		require.NoError(t, err)
		acl, _, err := allow.DACL()
		require.NoError(t, err)
		require.NoError(t, windows.SetNamedSecurityInfo(dir, windows.SE_FILE_OBJECT,
			windows.DACL_SECURITY_INFORMATION|windows.PROTECTED_DACL_SECURITY_INFORMATION, nil, nil, acl, nil))
	}()
	_, err = os.ReadDir(dir)
	require.ErrorIs(t, err, os.ErrPermission)
	path := filepath.Join(dir, "target")
	for _, content := range []string{"created", "replaced"} {
		require.NoError(t, saveDownload(strings.NewReader(content), path))
		got, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, content, string(got))
	}
	_, err = os.ReadDir(dir)
	require.ErrorIs(t, err, os.ErrPermission)
}

func TestDownloadStopsOnWindowsDACLChange(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "target")
	require.NoError(t, os.WriteFile(target, []byte("original"), 0o600))
	user, err := windows.GetCurrentProcessToken().GetTokenUser()
	require.NoError(t, err)
	setAccess := func(rights string) string {
		t.Helper()
		sd, err := windows.SecurityDescriptorFromString("D:P(A;;" + rights + ";;;" + user.User.Sid.String() + ")")
		require.NoError(t, err)
		acl, _, err := sd.DACL()
		require.NoError(t, err)
		require.NoError(t, windows.SetNamedSecurityInfo(target, windows.SE_FILE_OBJECT,
			windows.DACL_SECURITY_INFORMATION|windows.PROTECTED_DACL_SECURITY_INFORMATION, nil, nil, acl, nil))
		got, err := windows.GetNamedSecurityInfo(target, windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION)
		require.NoError(t, err)
		require.NotEmpty(t, got.String())
		return got.String()
	}
	before := setAccess("FA")
	var tightened string
	stream := io.MultiReader(strings.NewReader("partial"), downloadReadHook(func() {
		tightened = setAccess("FRFWSD")
		require.NotEqual(t, before, tightened)
	}))
	require.ErrorContains(t, saveDownload(stream, target), "access control list")
	require.NotEmpty(t, tightened)
	after, err := windows.GetNamedSecurityInfo(target, windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION)
	require.NoError(t, err)
	require.Equal(t, tightened, after.String())
	got, err := os.ReadFile(target)
	require.NoError(t, err)
	require.Equal(t, "original", string(got))
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, entries, 1)
}

func TestNewDownloadInheritsParentDACL(t *testing.T) {
	parent := t.TempDir()
	user, err := windows.GetCurrentProcessToken().GetTokenUser()
	require.NoError(t, err)
	// SYSTEM gets read access on immediate files only, not grandchildren.
	sd, err := windows.SecurityDescriptorFromString("D:P(A;OICI;FA;;;" + user.User.Sid.String() + ")(A;OINP;FR;;;SY)")
	require.NoError(t, err)
	acl, _, err := sd.DACL()
	require.NoError(t, err)
	require.NoError(t, windows.SetNamedSecurityInfo(parent, windows.SE_FILE_OBJECT,
		windows.DACL_SECURITY_INFORMATION|windows.PROTECTED_DACL_SECURITY_INFORMATION, nil, nil, acl, nil))

	direct := filepath.Join(parent, "direct")
	require.NoError(t, os.WriteFile(direct, nil, 0o666))
	dacl := func(path string) string {
		t.Helper()
		got, err := windows.GetNamedSecurityInfo(path, windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION)
		require.NoError(t, err)
		require.NotEmpty(t, got.String())
		return got.String()
	}
	want := dacl(direct)
	require.Contains(t, want, ";;;SY)")
	t.Run("private at creation", func(t *testing.T) {
		root, err := openDownloadRoot(parent)
		require.NoError(t, err)
		defer root.Close()
		var dst downloadAccess
		out, err := dst.createStage(root, "stage")
		require.NoError(t, err)
		defer out.Close()
		// Inspect the creation handle before any metadata restoration.
		got, err := windows.GetSecurityInfo(windows.Handle(out.Fd()), windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION)
		require.NoError(t, err)
		private, err := windows.SecurityDescriptorFromString("D:P(A;;FA;;;" + user.User.Sid.String() + ")")
		require.NoError(t, err)
		require.NotEmpty(t, private.String())
		require.Equal(t, private.String(), got.String())
		require.NoError(t, out.Close())
		require.NoError(t, os.Remove(filepath.Join(parent, "stage")))
	})

	target := filepath.Join(parent, "target")
	require.NoError(t, saveDownload(strings.NewReader("complete"), target))
	require.Equal(t, want, dacl(target))
	got, err := os.ReadFile(target)
	require.NoError(t, err)
	require.Equal(t, "complete", string(got))
	entries, err := os.ReadDir(parent)
	require.NoError(t, err)
	require.Len(t, entries, 2)
}

func TestDownloadPreservesWindowsDACL(t *testing.T) {
	user, err := windows.GetCurrentProcessToken().GetTokenUser()
	require.NoError(t, err)
	for _, mode := range []string{"inherited", "protected"} {
		t.Run(mode, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "target")
			require.NoError(t, os.WriteFile(path, []byte("original"), 0o600))
			if mode == "protected" {
				sd, err := windows.SecurityDescriptorFromString("D:P(A;;FA;;;" + user.User.Sid.String() + ")")
				require.NoError(t, err)
				acl, _, err := sd.DACL()
				require.NoError(t, err)
				require.NoError(t, windows.SetNamedSecurityInfo(path, windows.SE_FILE_OBJECT,
					windows.DACL_SECURITY_INFORMATION|windows.PROTECTED_DACL_SECURITY_INFORMATION, nil, nil, acl, nil))
			}
			readDACL := func() string {
				t.Helper()
				sd, err := windows.GetNamedSecurityInfo(path, windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION)
				require.NoError(t, err)
				require.NotEmpty(t, sd.String())
				return sd.String()
			}
			before := readDACL()
			if mode == "protected" {
				require.Contains(t, before, "D:P")
			}
			require.NoError(t, saveDownload(strings.NewReader("complete"), path))
			require.Equal(t, before, readDACL())
			got, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Equal(t, "complete", string(got))
		})
	}
}

package cmd

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/windows"
)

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
	target := filepath.Join(parent, "target")
	require.NoError(t, saveDownload(strings.NewReader("complete"), target))
	require.Equal(t, want, dacl(target))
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

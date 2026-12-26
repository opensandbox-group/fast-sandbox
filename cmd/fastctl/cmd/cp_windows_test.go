package cmd

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/windows"
)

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

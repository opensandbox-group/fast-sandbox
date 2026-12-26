package cmd

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDownloadClearsStagingOnlyDarwinACL(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "target")
	require.NoError(t, os.WriteFile(target, []byte("original"), 0o644))
	// Only children created after the original file inherit this denial.
	require.NoError(t, exec.Command("/bin/chmod", "+a",
		"everyone deny append,file_inherit,directory_inherit,only_inherit", dir).Run())
	control := filepath.Join(dir, "control")
	require.NoError(t, os.WriteFile(control, nil, 0o644))
	acl, err := exec.Command("/bin/ls", "-len", control).Output()
	require.NoError(t, err)
	require.Contains(t, string(acl), "inherited deny append")

	require.NoError(t, saveDownload(strings.NewReader("complete"), target))
	acl, err = exec.Command("/bin/ls", "-len", target).Output()
	require.NoError(t, err)
	require.NotContains(t, string(acl), "deny append")
}

func TestDownloadPreservesDarwinACL(t *testing.T) {
	for _, rule := range []string{"deny read", "deny readsecurity"} {
		t.Run(rule, func(t *testing.T) {
			if rule == "deny readsecurity" && os.Geteuid() == 0 {
				t.Skip("root can read the security metadata")
			}
			dir := t.TempDir()
			target := filepath.Join(dir, "target")
			require.NoError(t, os.WriteFile(target, []byte("original"), 0o644))
			before, err := os.Stat(target)
			require.NoError(t, err)
			require.NoError(t, exec.Command("/bin/chmod", "+a", "everyone "+rule, target).Run())

			err = saveDownload(strings.NewReader("complete"), target)
			want := "complete"
			if rule == "deny readsecurity" {
				require.ErrorIs(t, err, os.ErrPermission)
				want = "original"
			} else {
				require.NoError(t, err)
				acl, err := exec.Command("/bin/ls", "-len", target).Output()
				require.NoError(t, err)
				require.Contains(t, string(acl), "deny read")
				if os.Geteuid() != 0 {
					_, err := os.ReadFile(target)
					require.ErrorIs(t, err, os.ErrPermission)
				}
			}
			require.NoError(t, exec.Command("/bin/chmod", "-N", target).Run())
			after, err := os.Stat(target)
			require.NoError(t, err)
			require.Equal(t, before.Mode().Perm(), after.Mode().Perm())
			if rule == "deny readsecurity" {
				require.True(t, os.SameFile(before, after))
			}
			got, err := os.ReadFile(target)
			require.NoError(t, err)
			require.Equal(t, want, string(got))
			entries, err := os.ReadDir(dir)
			require.NoError(t, err)
			require.Len(t, entries, 1)
		})
	}
}

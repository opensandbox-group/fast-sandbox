package cmd

import (
	"strings"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

func TestUpdateFlagCombinations(t *testing.T) {
	originalClear := clearActionBindings
	t.Cleanup(func() { clearActionBindings = originalClear })
	for _, test := range []struct {
		flags    string
		conflict bool
	}{
		{"--expire-time 0 --failure-policy Manual", true},
		{"--recovery-timeout 120 --clear-actions", true},
		{"--action audit=on --expire-time 0", true},
		{"--action audit=on --clear-actions", true},
		{"--expire-time 0 --metadata owner=alice --delete-metadata tier", false},
		{"--action audit=on --action egress=null --clear-actions=false", false},
		{"--metadata owner=alice", false},
	} {
		t.Run(test.flags, func(t *testing.T) {
			ran := false
			cmd := &cobra.Command{
				Use:           updateCmd.Use,
				Args:          updateCmd.Args,
				PreRunE:       updateCmd.PreRunE,
				SilenceErrors: true,
				SilenceUsage:  true,
				Run:           func(*cobra.Command, []string) { ran = true },
			}
			for _, name := range []string{"expire-time", "failure-policy", "recovery-timeout", "action", "metadata", "delete-metadata"} {
				cmd.Flags().StringArray(name, nil, "")
			}
			cmd.Flags().BoolVar(&clearActionBindings, "clear-actions", false, "")
			cmd.SetArgs(append([]string{"demo"}, strings.Fields(test.flags)...))
			err := cmd.Execute()
			if test.conflict {
				require.Error(t, err)
				require.False(t, ran)
			} else {
				require.NoError(t, err)
				require.True(t, ran)
			}
		})
	}
}

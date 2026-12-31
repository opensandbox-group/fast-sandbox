//go:build !unix && !windows

package cmd

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestFallbackDownloadPublishesSuccessfully(t *testing.T) {
	dir := t.TempDir()
	for _, content := range []string{"created", "replaced"} {
		err := stageDownload(strings.NewReader(content), dir, "target")
		got, readErr := os.ReadFile(filepath.Join(dir, "target"))
		if readErr != nil || string(got) != content {
			t.Fatalf("read target after download: got %q, read error %v, download error %v", got, readErr, err)
		}
		if err != nil {
			t.Errorf("reported failure after publishing %q: %v", content, err)
		}
	}
}

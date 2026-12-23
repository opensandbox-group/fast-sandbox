//go:build !linux

package firecracker

import "os/exec"

func isolateMountNamespace(*exec.Cmd) {}

package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"fast-sandbox/internal/ublkd"
)

func newDeleteCommand() *cobra.Command {
	var storageOnly bool
	var owner string
	command := &cobra.Command{
		Use:   "delete <sandbox_id>",
		Short: "Stop a microVM and release its devices and state",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return deleteOwned(cmd.Context(), args[0], storageOnly, owner)
		},
	}
	command.Flags().BoolVar(&storageOnly, "storage-only", false, "release disks after the external runtime has confirmed exit")
	command.Flags().StringVar(&owner, "attachment-owner", "", "expected external runtime incarnation")
	return command
}

// firecrackerStopGrace is how long Firecracker gets to exit on SIGTERM before
// it is killed.
const firecrackerStopGrace = 3 * time.Second

// runDelete tears a sandbox down in strictly reversed create order and only
// removes its directories once every resource is released. A failed step
// keeps state.json (and the writable upper), so delete can simply be re-run
// (ADR-009). It also cleans up after a create that crashed before writing a
// complete state: teardown derives every resource from the sandbox id.
func deleteOwned(ctx context.Context, sandboxID string, storageOnly bool, owner string) error {
	if err := validateSandboxID(sandboxID); err != nil {
		return err
	}
	release, err := lockSandbox(sandboxID)
	if err != nil {
		return err
	}
	defer release()

	layout := newSandboxLayout(sandboxID)
	state, err := readState(layout.home)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("read ownership for sandbox %q: %w", sandboxID, err)
		}
		if storageOnly && owner != "" {
			return removeUncommittedClaim(layout)
		}
		if !pathExists(layout.home) && !pathExists(layout.runtime) {
			if storageOnly {
				return nil
			}
			return fmt.Errorf("sandbox %q not found", sandboxID)
		}
		state = sandboxState{SandboxID: sandboxID}
	} else if state.SandboxID != sandboxID {
		return fmt.Errorf("sandbox state owner %q does not match %q", state.SandboxID, sandboxID)
	}

	if err := checkDeleteOwner(state, storageOnly, owner); err != nil {
		return err
	}
	ublkd := newUblkdClient(global.ublkdSocket)
	if err := releaseOwnedResources(ctx, ublkd, layout, &state, storageOnly); err != nil {
		return fmt.Errorf("delete sandbox %q is incomplete; state kept, re-run delete to retry: %w", sandboxID, err)
	}
	if err := removeSandboxDirs(layout); err != nil {
		return err
	}
	if err := pruneSharedSnapfiles(ctx, ublkd, false); err != nil {
		fmt.Fprintf(os.Stderr, "warning: prune shared snapfiles: %v\n", err)
	}
	fmt.Printf("sandbox %s deleted\n", sandboxID)
	return nil
}

// The CLI holds its attachment lock here. A crash before the first owner
// commit can only leave the newly claimed directories and a temporary write.
func removeUncommittedClaim(layout sandboxLayout) error {
	var removable []string
	for _, dir := range []string{layout.runtime, layout.home} {
		info, err := os.Lstat(dir)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		if !info.IsDir() {
			return fmt.Errorf("uncommitted claim is not a directory: %s", dir)
		}
		entries, err := os.ReadDir(dir)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if dir != layout.home || !strings.HasPrefix(entry.Name(), ".write-") || !strings.HasSuffix(entry.Name(), ".tmp") || !entry.Type().IsRegular() {
				return fmt.Errorf("uncommitted claim retains unverified resources at %s", dir)
			}
			removable = append(removable, filepath.Join(dir, entry.Name()))
		}
		removable = append(removable, dir)
	}
	for _, entry := range removable {
		if err := os.Remove(entry); err != nil {
			return err
		}
	}
	return nil
}

func checkDeleteOwner(state sandboxState, storageOnly bool, owner string) error {
	if state.Owner != owner || owner != "" && !storageOnly {
		return fmt.Errorf("attachment owner mismatch for %s", state.SandboxID)
	}
	if storageOnly && state.Firecracker != nil {
		return fmt.Errorf("VM is owned by fsb-vm for %s", state.SandboxID)
	}
	return nil
}

// deviceReleaser is the part of the ublkd client teardown needs.
type deviceReleaser interface {
	List(ctx context.Context) ([]ublkdDevice, error)
	Release(ctx context.Context, devID int) error
}

type sandboxStorageReleaser interface {
	deviceReleaser
	FenceAdd(ctx context.Context, config string) error
}

// releaseSandbox composes process teardown with storage cleanup for delete and
// create rollback. Stop must prove that the VM is no longer using its devices.
func releaseSandbox(ctx context.Context, ublkd sandboxStorageReleaser, layout sandboxLayout, state *sandboxState) error {
	return releaseOwnedResources(ctx, ublkd, layout, state, state.Owner != "")
}

func releaseOwnedResources(ctx context.Context, ublkd sandboxStorageReleaser, layout sandboxLayout, state *sandboxState, storageOnly bool) error {
	alias, err := sharedSnapfilesAlias(layout.home)
	if err != nil {
		return err
	}
	if alias != "" {
		if state.SharedSnapfiles != "" && state.SharedSnapfiles != alias {
			return errors.New("shared snapfiles lease disagrees with its alias")
		}
		state.SharedSnapfiles = alias
	}
	state.Phase = phaseDeleting
	if err := persistDeleteState(layout, state); err != nil {
		return err
	}
	if storageOnly {
		return releaseSandboxStorage(ctx, ublkd, layout, state)
	}
	if err := stopFirecracker(state.Firecracker, layout.apiSocket); err != nil {
		return fmt.Errorf("stop firecracker: %w", err)
	}
	state.Firecracker = nil
	if err := persistDeleteState(layout, state); err != nil {
		return err
	}
	return releaseSandboxStorage(ctx, ublkd, layout, state)
}

func persistDeleteState(layout sandboxLayout, state *sandboxState) error {
	if !pathExists(layout.home) {
		return nil
	}
	return writeState(layout.home, state)
}

// releaseSandboxStorage retires private attachments and then drops the attempt's
// shared lease. A missing device path in the durable record can mean that the
// daemon is still handling the request, even if its caller has exited.
func releaseSandboxStorage(ctx context.Context, ublkd sandboxStorageReleaser, layout sandboxLayout, state *sandboxState) (resultErr error) {
	defer func() {
		resultErr = errors.Join(resultErr, persistDeleteState(layout, state))
	}()
	if state.Rootfs != nil && state.Rootfs.DevPath == "" {
		if err := ublkd.FenceAdd(ctx, layout.rootfsConfig); err != nil {
			return fmt.Errorf("resolve pending rootfs attachment: %w", err)
		}
	}
	if state.SharedSnapfiles == "" && state.Snapfiles != nil && state.Snapfiles.DevPath == "" {
		if err := ublkd.FenceAdd(ctx, layout.snapfilesConfig); err != nil {
			return fmt.Errorf("resolve pending snapfiles attachment: %w", err)
		}
	}

	var failures []error
	if err := os.Remove(layout.rootfsLink); err != nil && !os.IsNotExist(err) {
		failures = append(failures, fmt.Errorf("remove rootfs drive link: %w", err))
	}
	var unmountErr error
	if state.SharedSnapfiles == "" && state.RootfsMetadataSHA256 == "" {
		unmountErr = unmount(layout.mountPoint)
	}
	if unmountErr != nil {
		failures = append(failures, fmt.Errorf("umount snapfiles: %w", unmountErr))
	}

	listed, err := listDevicesWithBudget(ctx, ublkd, dialBudgetFor(ublkd))
	if err != nil {
		return errors.Join(append(failures, fmt.Errorf("list ublkd devices: %w", err))...)
	}
	listed, rootfsErr := releaseSandboxDevice(ctx, ublkd, listed, layout.rootfsConfig, "rootfs", &state.Rootfs)
	if rootfsErr != nil {
		failures = append(failures, rootfsErr)
	}
	if unmountErr == nil && state.SharedSnapfiles == "" {
		if isDialFailure(rootfsErr) {
			failures = append(failures, fmt.Errorf("release snapfiles device: %w", errors.Unwrap(rootfsErr)))
		} else if _, snapErr := releaseSandboxDevice(ctx, ublkd, listed, layout.snapfilesConfig, "snapfiles", &state.Snapfiles); snapErr != nil {
			failures = append(failures, snapErr)
		}
	}
	if len(failures) == 0 {
		return releaseSharedSnapfilesLease(layout.home, state)
	}
	return errors.Join(failures...)
}

// stopFirecracker terminates the sandbox's VMM. The recorded identity is
// trusted only while it still matches the live process; otherwise (never
// recorded, or stale) procfs is searched for the process serving apiSocket,
// which no other sandbox can use.
func stopFirecracker(recorded *processRecord, apiSocket string) error {
	target := recorded
	if !target.alive() {
		found, err := findProcessByArgs("--api-sock", apiSocket)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		target = found
	}
	if target == nil {
		return nil
	}
	return terminateProcess(*target, firecrackerStopGrace)
}

type listedDevices struct {
	devices []ublkdDevice
	stamp   ublkdSocketStamp
}

func isDialFailure(err error) bool {
	return err != nil && ublkd.IsDialError(err)
}

func releaseSandboxDevice(ctx context.Context, client deviceReleaser, listed listedDevices, config, role string, record **deviceRecord) (listedDevices, error) {
	fresh, _, err := releaseOwnedWithFreshList(ctx, client, listed, config)
	if err != nil {
		return fresh, fmt.Errorf("release %s device: %w", role, err)
	}
	*record = nil
	return fresh, nil
}

// releaseOwnedDevicesByConfig lists the daemon's current devices and releases
// only those whose config ownership identity matches. It returns the match
// count so a caller with an unknown Add outcome does not mistake an empty List
// for proof that an in-flight Add has finished. It never trusts a possibly
// recycled dev_id.
func releaseOwnedDevicesByConfig(ctx context.Context, client deviceReleaser, config string) (int, error) {
	listed, err := listDevicesWithBudget(ctx, client, dialBudgetFor(client))
	if err != nil {
		return 0, fmt.Errorf("list ublkd devices for config %s: %w", config, err)
	}
	_, matches, err := releaseOwnedWithFreshList(ctx, client, listed, config)
	return matches, err
}

// A dial or socket-generation mismatch during Release means ublkd restarted and
// may have reassigned dev_ids; discard the /v1/list snapshot and re-match.
func releaseOwnedWithFreshList(ctx context.Context, client deviceReleaser, listed listedDevices, config string) (listedDevices, int, error) {
	totalMatches, err := releaseOwnedDevices(ctx, client, listed, config)
	if err == nil || !ublkd.IsDialError(err) {
		return listed, totalMatches, err
	}
	budget := dialBudgetFor(client)
	if budget <= 0 {
		return listedDevices{}, totalMatches, err
	}
	deadline := time.Now().Add(budget)
	retryErr := ublkd.RetryDial(ctx, budget, func() error {
		fresh, listErr := listDevicesWithBudget(ctx, client, time.Until(deadline))
		if listErr != nil {
			return fmt.Errorf("list ublkd devices for config %s: %w", config, listErr)
		}
		listed = fresh
		matches, relErr := releaseOwnedDevices(ctx, client, listed, config)
		totalMatches += matches
		return relErr
	})
	if retryErr != nil {
		return listedDevices{}, totalMatches, retryErr
	}
	return listed, totalMatches, nil
}

func dialBudgetFor(client deviceReleaser) time.Duration {
	if c, ok := client.(*ublkdClient); ok {
		return c.dialRetryBudget
	}
	return ublkd.DefaultDialRetryBudget
}

func listDevicesWithBudget(ctx context.Context, client deviceReleaser, budget time.Duration) (listedDevices, error) {
	if c, ok := client.(*ublkdClient); ok {
		devices, stamp, err := c.listGeneration(ctx, budget)
		return listedDevices{devices: devices, stamp: stamp}, err
	}
	devices, err := client.List(ctx)
	return listedDevices{devices: devices}, err
}

func releaseDeviceWithStamp(ctx context.Context, client deviceReleaser, devID int, stamp ublkdSocketStamp) error {
	if c, ok := client.(*ublkdClient); ok {
		return c.releaseGeneration(ctx, devID, stamp)
	}
	return client.Release(ctx, devID)
}

// releaseOwnedDevices detaches every device ublkd lists under config and
// returns the match count. Release (not Del) parks a pooled device back in the
// idle pool. Devices match by config path, since a recorded dev_id may already
// belong to another sandbox.
func releaseOwnedDevices(ctx context.Context, client deviceReleaser, listed listedDevices, config string) (int, error) {
	matches := 0
	var failures []error
	for _, device := range listed.devices {
		if device.Config != config {
			continue
		}
		if err := releaseDeviceWithStamp(ctx, client, device.DevID, listed.stamp); err != nil {
			if ublkd.IsDialError(err) {
				return matches, err
			}
			matches++
			failures = append(failures, err)
			continue
		}
		matches++
	}
	return matches, errors.Join(failures...)
}

// removeSandboxDirs deletes the runtime directory, then the home holding
// state.json, so an interrupted removal still leaves the record behind.
func removeSandboxDirs(layout sandboxLayout) error {
	if err := os.RemoveAll(layout.runtime); err != nil {
		return fmt.Errorf("remove runtime directory %s: %w", layout.runtime, err)
	}
	if err := os.RemoveAll(layout.home); err != nil {
		return fmt.Errorf("remove state directory %s: %w", layout.home, err)
	}
	return nil
}

func pathExists(path string) bool {
	_, err := os.Lstat(path)
	return err == nil
}

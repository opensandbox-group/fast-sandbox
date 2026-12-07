package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/spf13/cobra"

	"fast-sandbox/internal/ublkd"
)

func newDeleteCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "delete <sandbox_id>",
		Short: "Stop a microVM and release its devices and state",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runDelete(cmd.Context(), args[0])
		},
	}
}

// firecrackerStopGrace is how long Firecracker gets to exit on SIGTERM before
// it is killed.
const firecrackerStopGrace = 3 * time.Second

// runDelete tears a sandbox down in strictly reversed create order and only
// removes its directories once every resource is released. A failed step
// keeps state.json (and the writable upper), so delete can simply be re-run
// (ADR-009). It also cleans up after a create that crashed before writing a
// complete state: teardown derives every resource from the sandbox id.
func runDelete(ctx context.Context, sandboxID string) error {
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
		if !pathExists(layout.home) && !pathExists(layout.runtime) {
			return fmt.Errorf("sandbox %q not found", sandboxID)
		}
		if !errors.Is(err, os.ErrNotExist) {
			fmt.Fprintf(os.Stderr, "warning: ignoring unreadable state of sandbox %s: %v\n", sandboxID, err)
		}
		state = sandboxState{SandboxID: sandboxID}
	}

	ublkd := newUblkdClient(global.ublkdSocket)
	if err := releaseSandbox(ctx, ublkd, layout, &state); err != nil {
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

// deviceReleaser is the part of the ublkd client teardown needs.
type deviceReleaser interface {
	List(ctx context.Context) ([]ublkdDevice, error)
	Release(ctx context.Context, devID int) error
}

// releaseSandbox frees every resource of a sandbox, shared by delete and by
// the create rollback. Resources are identified by the sandbox layout, not by
// recorded numbers alone: Firecracker by its verified process identity (or,
// if the PID was never recorded, by its unique --api-sock argument) and the
// ublk devices by the config path ublkd lists them under. Each released
// resource is cleared from state as it goes; the returned error lists the
// steps that still hold resources.
func releaseSandbox(ctx context.Context, ublkd deviceReleaser, layout sandboxLayout, state *sandboxState) error {
	var failures []error
	persist := func() {
		// The home may already be gone (a create that crashed before its
		// first write); there is nothing to record into then.
		if !pathExists(layout.home) {
			return
		}
		if err := writeState(layout.home, state); err != nil {
			failures = append(failures, err)
		}
	}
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
	persist()

	// The VMM holds both devices open; nothing below is safe while it runs.
	if err := stopFirecracker(state.Firecracker, layout.apiSocket); err != nil {
		return errors.Join(append(failures, fmt.Errorf("stop firecracker: %w", err))...)
	}
	state.Firecracker = nil
	persist()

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
	// The snapfiles device stays attached while its filesystem is mounted.
	if unmountErr == nil && state.SharedSnapfiles == "" {
		if isDialFailure(rootfsErr) {
			failures = append(failures, fmt.Errorf("release snapfiles device: %w", errors.Unwrap(rootfsErr)))
		} else if _, snapErr := releaseSandboxDevice(ctx, ublkd, listed, layout.snapfilesConfig, "snapfiles", &state.Snapfiles); snapErr != nil {
			failures = append(failures, snapErr)
		}
	}
	// Only drop the shared lease after the VMM is stopped and private devices released.
	if len(failures) == 0 {
		if err := releaseSharedSnapfilesLease(layout.home, state); err != nil {
			failures = append(failures, err)
		}
	}
	persist()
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
	fresh, matches, err := releaseOwnedWithFreshList(ctx, client, listed, config)
	if err != nil {
		return fresh, fmt.Errorf("release %s device: %w", role, err)
	}
	if *record != nil && (*record).addOutcomeUnknown && matches == 0 {
		return fresh, fmt.Errorf("ublkd add of %s may still be in flight; keeping its backing files", config)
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

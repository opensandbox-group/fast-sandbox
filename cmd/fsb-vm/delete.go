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
	state, err := readDeleteState(layout.home)
	if err != nil {
		homeExists, homeErr := pathState(layout.home)
		if homeErr != nil {
			return fmt.Errorf("stat sandbox home %s: %w", layout.home, homeErr)
		}
		runtimeExists, runtimeErr := pathState(layout.runtime)
		if runtimeErr != nil {
			return fmt.Errorf("stat sandbox runtime %s: %w", layout.runtime, runtimeErr)
		}
		if !homeExists && !runtimeExists {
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
type fastReleaseToken struct {
	devID int
	stamp ublkdSocketStamp
	valid bool
}

func consumeFastReleaseToken(rec *deviceRecord) fastReleaseToken {
	if rec == nil || rec.addOutcomeUnknown || rec.DevID < 0 || rec.DevPath == "" || rec.Socket == nil {
		return fastReleaseToken{}
	}
	stamp, ok := rec.Socket.stamp()
	rec.Socket = nil
	if !ok {
		return fastReleaseToken{}
	}
	return fastReleaseToken{devID: rec.DevID, stamp: stamp, valid: true}
}

type lazyDeviceLister struct {
	client    deviceReleaser
	listed    listedDevices
	hasListed bool
}

func (l *lazyDeviceLister) ensure(ctx context.Context) error {
	if l.hasListed {
		return nil
	}
	listed, err := listDevicesWithBudget(ctx, l.client, dialBudgetFor(l.client))
	if err != nil {
		return fmt.Errorf("list ublkd devices: %w", err)
	}
	l.listed = listed
	l.hasListed = true
	return nil
}

func (l *lazyDeviceLister) release(ctx context.Context, token fastReleaseToken, config, role string, record **deviceRecord) (error, error) {
	if token.valid {
		if err := releaseDeviceWithStamp(ctx, l.client, token.devID, token.stamp); err == nil {
			*record = nil
			return nil, nil
		}
	}
	if listErr := l.ensure(ctx); listErr != nil {
		return listErr, nil
	}
	var relErr error
	l.listed, relErr = releaseSandboxDevice(ctx, l.client, l.listed, config, role, record)
	return nil, relErr
}

var (
	readDeleteState    = readState
	persistDeleteState = writeStateAtomic
	lstatDeletePath    = os.Lstat
)

func pathState(path string) (bool, error) {
	_, err := lstatDeletePath(path)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return false, err
}

func releaseSandbox(ctx context.Context, ublkd deviceReleaser, layout sandboxLayout, state *sandboxState) error {
	var failures []error
	persistState := func() (bool, error) {
		// The home may already be gone (a create that crashed before its
		// first write); there is nothing to record into then. Only treat
		// confirmed ENOENT as absence; any other stat or write error must
		// fail closed before releasing devices so a stale on-disk fast-release
		// token can never outlive device ownership. Use atomic tmp+rename
		// without fsync: process-crash retries see the renamed state.json in
		// page cache, while a host reboot invalidates ublkd's socket stamp.
		homeExists, statErr := pathState(layout.home)
		if statErr != nil {
			err := fmt.Errorf("stat sandbox home %s: %w", layout.home, statErr)
			failures = append(failures, err)
			return false, err
		}
		if !homeExists {
			return false, nil
		}
		if err := persistDeleteState(layout.home, state); err != nil {
			failures = append(failures, err)
			return false, err
		}
		return true, nil
	}
	if err := syncSharedSnapfilesAlias(layout.home, state); err != nil {
		return err
	}
	state.Phase = phaseDeleting
	_, _ = persistState()

	// The VMM holds both devices open; nothing below is safe while it runs.
	if err := stopFirecracker(state.Firecracker, layout.apiSocket); err != nil {
		return errors.Join(append(failures, fmt.Errorf("stop firecracker: %w", err))...)
	}
	state.Firecracker = nil

	if err := os.Remove(layout.rootfsLink); err != nil && !os.IsNotExist(err) {
		failures = append(failures, fmt.Errorf("remove rootfs drive link: %w", err))
	}
	unmountErr := unmountPrivateSnapfiles(layout.mountPoint, state)
	if unmountErr != nil {
		failures = append(failures, fmt.Errorf("umount snapfiles: %w", unmountErr))
	}

	// Single-image RootfsOnly sandboxes carry inline metadata under mnt and
	// never allocate a private snapfiles device unless Snapfiles was recorded.
	needSnapfilesRelease := unmountErr == nil && state.SharedSnapfiles == "" &&
		(state.RootfsMetadataSHA256 == "" || state.Snapfiles != nil)

	rootfsToken := consumeFastReleaseToken(state.Rootfs)
	var snapToken fastReleaseToken
	if needSnapfilesRelease {
		snapToken = consumeFastReleaseToken(state.Snapfiles)
	}
	// Clear the one-shot fast-release socket tokens on disk before dialing
	// /v1/release so an interrupted delete retry always falls back to /v1/list
	// config matching and can never release a pooled dev_id recycled to another VM.
	// Return any non-ENOENT stat or persistence error before either release path
	// runs regardless of in-memory token flags: when state.json could not be read
	// or home could not be stat'd, an on-disk token may still exist and must not
	// survive past device release.
	persisted, persistErr := persistState()
	if persistErr != nil {
		return errors.Join(failures...)
	}
	if !persisted {
		rootfsToken.valid = false
		snapToken.valid = false
	}

	lister := lazyDeviceLister{client: ublkd}
	listErr, rootfsErr := lister.release(ctx, rootfsToken, layout.rootfsConfig, "rootfs", &state.Rootfs)
	if listErr != nil {
		return errors.Join(append(failures, listErr)...)
	}
	if rootfsErr != nil {
		failures = append(failures, rootfsErr)
	}

	// The snapfiles device stays attached while its filesystem is mounted.
	if needSnapfilesRelease {
		if isDialFailure(rootfsErr) {
			failures = append(failures, fmt.Errorf("release snapfiles device: %w", errors.Unwrap(rootfsErr)))
		} else {
			snapListErr, snapErr := lister.release(ctx, snapToken, layout.snapfilesConfig, "snapfiles", &state.Snapfiles)
			if snapListErr != nil {
				return errors.Join(append(failures, snapListErr)...)
			}
			if snapErr != nil {
				failures = append(failures, snapErr)
			}
		}
	}
	// Only drop the shared lease after the VMM is stopped and private devices released.
	if len(failures) == 0 {
		if err := releaseSharedSnapfilesLease(layout.home, state); err != nil {
			failures = append(failures, err)
		}
	}
	_, _ = persistState()
	return errors.Join(failures...)
}

func syncSharedSnapfilesAlias(home string, state *sandboxState) error {
	alias, err := sharedSnapfilesAlias(home)
	if err != nil {
		return err
	}
	if alias == "" {
		return nil
	}
	if state.SharedSnapfiles != "" && state.SharedSnapfiles != alias {
		return errors.New("shared snapfiles lease disagrees with its alias")
	}
	state.SharedSnapfiles = alias
	return nil
}

func unmountPrivateSnapfiles(mountPoint string, state *sandboxState) error {
	if state.SharedSnapfiles != "" || state.RootfsMetadataSHA256 != "" {
		return nil
	}
	return unmount(mountPoint)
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

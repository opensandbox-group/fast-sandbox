package directvm

import (
	"context"
	"errors"
	"fmt"

	"fast-sandbox/internal/observability"
)

func (d *DirectVM[Record, BootData]) prepareDisk(ctx context.Context, ref VMRef, source ArtifactRef, attached *DiskAttachment) (DiskAttachment, error) {
	if attached != nil {
		return *attached, nil
	}
	if storage := d.Artifacts.Storage(source); storage != nil {
		return storage.Prepare(ctx, DiskRef{VM: ref}, source)
	}
	return DiskAttachment{}, errors.New("boot provider returned no writable disk")
}

func (d *DirectVM[Record, BootData]) bootOwner(record Record) (VMRef, ArtifactRef, error) {
	state := record.Lifecycle()
	ref := VMRef{Identity: state.Config.Identity}
	if state.BootSource != nil {
		return ref, *state.BootSource, nil
	}
	source, err := d.Artifacts.Source(state.Config)
	return ref, source, err
}

func (d *DirectVM[Record, BootData]) recoverBootProtection(ctx context.Context, record Record) (PlatformState, error) {
	state := record.Lifecycle()
	facts := d.Adapter.InspectAttempt(ctx, record)
	if facts.Exited {
		return PlatformState{}, nil
	}
	ref, source, err := d.bootOwner(record)
	if err != nil {
		return PlatformState{}, err
	}
	platform, err := d.Artifacts.RecoverBoot(ctx, ref, source)
	if err != nil {
		return PlatformState{}, err
	}
	// Legacy jailed Full clones stored their writable disk inside the jail.
	if storage := d.Artifacts.Storage(source); storage != nil && (state.BootSource != nil || state.Phase == Running && facts.ProtectedNativeDisk) {
		_, err = storage.Recover(ctx, DiskRef{VM: ref})
	}
	return platform, err
}

func (d *DirectVM[Record, BootData]) releaseBoot(ctx context.Context, record Record) (resultErr error) {
	ctx, span := observability.Start(ctx, d.TracePrefix+".delete.oci_release")
	defer func() { observability.End(span, resultErr) }()
	ref, source, err := d.bootOwner(record)
	if err != nil {
		return err
	}
	if storage := d.Artifacts.Storage(source); storage != nil {
		if err := storage.Release(ctx, DiskRef{VM: ref}); err != nil {
			return fmt.Errorf("release writable disk: %w", err)
		}
	}
	return d.Artifacts.ReleaseBoot(ctx, ref, source)
}

func (d *DirectVM[Record, BootData]) importPlatformState(ctx context.Context, record Record, platform PlatformState) {
	if d.StateImporter == nil {
		return
	}
	state := record.Lifecycle()
	_, source, err := d.bootOwner(record)
	if err != nil {
		return
	}
	if state.Config.Desired.Restore != nil {
		if platform.CheckpointDirectory != "" {
			d.StateImporter.ImportCheckpoint(ctx, state.Config, source, platform.CheckpointDirectory)
		}
	} else if platform.TemplateDirectory != "" {
		d.StateImporter.ImportTemplate(ctx, state.Config, source, platform.TemplateDirectory)
	}
}

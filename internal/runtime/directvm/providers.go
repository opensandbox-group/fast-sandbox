package directvm

import (
	"context"

	"fast-sandbox/internal/observability"
)

func (d *DirectVM[Record, BootInputs]) bootOwner(record Record) (VMRef, ArtifactRef, error) {
	state := record.Lifecycle()
	ref := VMRef{Identity: state.Config.Identity}
	if state.BootSource != nil {
		return ref, *state.BootSource, nil
	}
	source, err := d.Artifacts.Source(state.Config)
	return ref, source, err
}

func (d *DirectVM[Record, BootInputs]) recoverBootProtection(ctx context.Context, record Record) (PlatformState, error) {
	facts := d.Engine.InspectAttempt(ctx, record)
	if facts.State == MachineExited {
		return PlatformState{}, nil
	}
	ref, source, err := d.bootOwner(record)
	if err != nil {
		return PlatformState{}, err
	}
	return d.Artifacts.RecoverBoot(ctx, ref, source)
}

func (d *DirectVM[Record, BootInputs]) releaseBoot(ctx context.Context, record Record) (resultErr error) {
	ctx, span := observability.Start(ctx, d.TracePrefix+".delete.oci_release")
	defer func() { observability.End(span, resultErr) }()
	ref, source, err := d.bootOwner(record)
	if err != nil {
		return err
	}
	return d.Artifacts.ReleaseBoot(ctx, ref, source)
}

func (d *DirectVM[Record, BootInputs]) importPlatformState(ctx context.Context, record Record, platform PlatformState) {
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

# Fast Sandbox documentation

Fast Sandbox documentation is organized by reader intent:

- **Getting started** provides a runnable first experience.
- **Concepts** explain architecture, invariants, and failure semantics.
- **Guides** describe operational and integration tasks.
- **Reference** defines stable API, CLI, configuration, and capability contracts.

## Getting started

- [Quick Start](getting-started/quickstart.md)

## Concepts

- [Architecture](concepts/architecture.md)
- [Control plane](concepts/control-plane.md)
- [Sandbox lifecycle](concepts/sandbox-lifecycle.md)
- [Private networking](concepts/networking.md)
- [Data plane](concepts/data-plane.md)
- [Infra Components](concepts/infra-components.md)
- [Sandbox Actions](concepts/sandbox-actions.md)
- [Scheduling and capacity](concepts/scheduling-and-capacity.md)

## Guides

- [Deployment](guides/deployment.md)
- [OpenSandbox integration](guides/opensandbox-integration.md)
- [OpenSandbox Execd](guides/opensandbox-execd.md)
- [SandboxTemplate builder](guides/sandboxtemplate-builder.md)
- [OverlayBD OCI quick start](guides/overlaybd-oci-sandboxes.md)
- [Sandbox Snapshots](guides/sandbox-snapshots.md)
- [Pause, resume, and snapshot integration](guides/pause-resume-snapshot-integration.md)
- [Artifact manifest reference](guides/artifact-manifest-reference.md)
- [Memory reclamation](guides/memory-reclamation.md)
- [Private registries](guides/private-registries.md)
- [Secure runtimes](guides/secure-runtimes.md)
- [Runtime node installation](guides/runtime-node-installation.md)
- [Runtime environments](guides/runtime-environments.md)
- [Sandbox Actions](guides/sandbox-actions.md)
- [Resource-aware overcommit tuning](guides/resource-aware-overcommit-tuning.md)
- [Resource-aware capacity validation](guides/resource-aware-capacity-validation.md)
- [Observability](guides/observability.md)
- [Component file logging and rotation](guides/component-logging.md)
- [Performance](guides/performance.md)
- [Testing](guides/testing.md)
- [Firecracker integration environment](guides/firecracker-integration-env.md)
- [Firecracker runtime E2E](guides/firecracker-runtime-e2e.md)
- [Firecracker full-chain E2E](guides/firecracker-chain-e2e.md)
- [Snapshot CPU compatibility](guides/snapshot-cpu-compatibility.md)
- [fsb-vm CLI user guide](guides/fsb-vm-user-guide.en.md)
- [fsb-vm 命令行使用指南](guides/fsb-vm-user-guide.md)

## Reference

- [API](reference/api.md)
- [VM discovery metadata](reference/vm-metadata.md)
- [Infra Components](reference/infra-components.md)
- [fastctl](reference/fastctl.md)
- [Configuration](reference/configuration.md)
- [Runtime support](reference/runtime-support.md)

## Design and decisions

These documents explain architectural decisions and the rules they give to an
implementation. Pages for planned changes identify their implementation status.

- [Resource-aware overcommit placement](design/resource-aware-overcommit-placement.md)
  — implemented from [Issue #115](https://github.com/opensandbox-group/fast-sandbox/issues/115)
- [SandboxPool scaling and rolling upgrades](design/sandboxpool-scaling-and-rolling-upgrades.md)
  — ResourceAware scaling, mixed admission, and rollout rules
- [ADR: fsb-vm CLI](design/adr-fsb-vm-cli.en.md)
  — standalone OCI/OverlayBD VM lifecycle CLI architecture
- [ADR: fsb-vm CLI (中文)](design/adr-fsb-vm-cli.md)
  — Chinese companion ADR for `fsb-vm`
- [fsb-vm CLI glossary (中文)](design/fsb-vm-cli-glossary.md)
  — domain terminology for `fsb-vm`

## Documentation policy

Start major changes with a short GitHub Issue discussion; write a [Fast Sandbox Enhancement Proposal (FSEP)](../fseps/README.md) when a full design is needed. The [FSEP contributing guide](../fseps/CONTRIBUTING.md) keeps review focused on compatibility, testing, and rollback. Small fixes and local improvements can go directly to a PR.

Published documentation describes the current product contract:

- concepts explain why the system works this way;
- guides explain how to deploy, operate, or integrate it;
- reference pages define exact fields, APIs, commands, and defaults.

Working design notes, implementation plans, review notes, and branch-specific
investigations belong under the repository-local `.dev/` directory. The
directory is ignored by Git and is never a source of truth. When a design is
implemented, its stable behavior must be incorporated into the relevant
concept, guide, and reference pages in the same change.

Shared design decisions belong in GitHub Issues, Pull Requests, or FSEPs according to their scope. They must not depend on ignored local files. Proposals record planned changes and decisions; implemented behavior must still be documented in the relevant concept, guide, and reference pages.

Documentation is maintained in U.S. English by default. Explicitly required
localized companion guides may coexist with and link to their English version.
Branch-specific plans, implementation logs, and superseded designs are not
part of the published documentation set.

package fastpath

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	"sigs.k8s.io/controller-runtime/pkg/client"

	pb "fast-sandbox/api/proto/v2"
	api "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/assignment"
	"fast-sandbox/internal/controlplane/placement"
	"fast-sandbox/internal/ocitemplate"
)

// CreateRootfsSandbox pins the source before resolving capacity. The separate
// method makes an older controller reject the request before persisting intent.
func (s *Server) CreateRootfsSandbox(ctx context.Context, in *pb.CreateRootfsSandboxRequest) (*pb.CreateSandboxResponse, error) {
	if in.GetCreate() == nil {
		return nil, status.Error(codes.InvalidArgument, "create is required")
	}
	req := proto.Clone(in.Create).(*pb.CreateSandboxRequest)
	parsed, err := s.parseCreateRequest(req)
	if err != nil {
		return nil, err
	}
	ns := req.Namespace
	intent, err := canonicalRootfsCreateIntent(req, in)
	if err != nil {
		return nil, err
	}
	wire, err := proto.MarshalOptions{Deterministic: true}.Marshal(intent)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	h := sha256.Sum256(wire)
	intentHash := hex.EncodeToString(h[:])
	var prior api.Sandbox
	err = s.K8sClient.Get(ctx, client.ObjectKey{Namespace: ns, Name: req.RequestId}, &prior)
	if err == nil {
		pinned := prior.Annotations[assignment.AnnotationRootfsBootDigest]
		if pinned == "" || prior.Spec.Resources == nil || !strings.HasSuffix(prior.Annotations[assignment.AnnotationCreateSpecHash], ":"+intentHash) {
			return nil, status.Error(codes.AlreadyExists, "request ID belongs to a different create intent")
		}
		hint := createAffinityHint{resolved: true}
		pinnedAffinity, affinityErr := assignment.PlacementAffinityFromAnnotation(&prior)
		if affinityErr != nil {
			return nil, status.Errorf(codes.FailedPrecondition, "invalid placement affinity on existing Sandbox: %v", affinityErr)
		}
		if pinnedAffinity != nil && pinnedAffinity.Mode == assignment.PlacementAffinityModeRequired {
			hint.affinity = placement.FastletAffinity{
				Mode:        placement.AffinityRequired,
				FastletName: pinnedAffinity.FastletName,
				PodUID:      pinnedAffinity.FastletPodUID,
			}
			hint.sourceSnapshotName = pinnedAffinity.SourceSnapshotName
		} else if existingAssignment, assignErr := assignment.AssignmentFromAnnotation(&prior); assignErr == nil && existingAssignment == nil {
			if _, _, sourceHint, resolveErr := s.resolveRootfsSource(ctx, req, in); resolveErr == nil {
				hint = sourceHint
			}
		}
		limits := prior.Spec.Resources.Limits
		req.Resources = &pb.SandboxResourceRequirements{Limits: &pb.ComputeResourceProfile{Cpu: limits.CPU.String(), Memory: limits.Memory.String()}}
		return s.createSandbox(ctx, req, parsed, pinned, intentHash, prior.UID, hint)
	}
	if !apierrors.IsNotFound(err) {
		return nil, grpcKubernetesError(err)
	}
	sum, defaults, affinityHint, err := s.resolveRootfsSource(ctx, req, in)
	if err != nil {
		return nil, err
	}
	supplied := req.GetResources().GetLimits()
	cpu, mem := supplied.GetCpu(), supplied.GetMemory()
	if cpu == "" {
		cpu = defaults.GetCpu()
	}
	if mem == "" {
		mem = defaults.GetMemory()
	}
	limits := &pb.SandboxResourceRequirements{Limits: &pb.ComputeResourceProfile{Cpu: cpu, Memory: mem}}
	resources, err := apiSandboxResourceRequirements(limits)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	maxCPU := resource.MustParse("32")
	minCPU := resource.MustParse("10m")
	bytes := resources.Limits.Memory.Value()
	exact := bytes > 0 && resources.Limits.Memory.Cmp(*resource.NewQuantity(bytes, resource.BinarySI)) == 0
	if resources.Limits.CPU.Cmp(maxCPU) > 0 || resources.Limits.CPU.Cmp(minCPU) < 0 || !exact || bytes%(1<<20) != 0 {
		return nil, status.Error(codes.InvalidArgument, "RootfsOnly requires 10m..32 CPUs and positive whole MiB memory")
	}
	limits.Limits.Cpu = resources.Limits.CPU.String()
	limits.Limits.Memory = resources.Limits.Memory.String()
	req.Resources = limits
	return s.createSandbox(ctx, req, parsed, sum, intentHash, "", affinityHint)
}

func canonicalRootfsCreateIntent(req *pb.CreateSandboxRequest, in *pb.CreateRootfsSandboxRequest) (*pb.CreateRootfsSandboxRequest, error) {
	intent := &pb.CreateRootfsSandboxRequest{Source: in.Source}
	if supplied := req.GetResources().GetLimits(); supplied != nil {
		var err error
		supplied.Cpu, err = canonicalOverrideQuantity(supplied.Cpu, resource.DecimalSI)
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
		supplied.Memory, err = canonicalOverrideQuantity(supplied.Memory, resource.BinarySI)
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
		intent.Create = &pb.CreateSandboxRequest{Resources: req.Resources}
	}
	if artifact := in.GetArtifact(); artifact != nil {
		intent.Source = &pb.CreateRootfsSandboxRequest_Artifact{
			Artifact: &pb.RootfsArtifactSource{
				ManifestRef:    strings.TrimSpace(artifact.GetManifestRef()),
				ArtifactDigest: strings.ToLower(strings.TrimSpace(artifact.GetArtifactDigest())),
			},
		}
		var inheritedCPU, inheritedMem string
		var err error
		if req.GetResources().GetLimits().GetCpu() == "" {
			inheritedCPU, err = canonicalOverrideQuantity(strings.TrimSpace(in.GetSourceLimits().GetCpu()), resource.DecimalSI)
			if err != nil {
				return nil, status.Error(codes.InvalidArgument, err.Error())
			}
		}
		if req.GetResources().GetLimits().GetMemory() == "" {
			inheritedMem, err = canonicalOverrideQuantity(strings.TrimSpace(in.GetSourceLimits().GetMemory()), resource.BinarySI)
			if err != nil {
				return nil, status.Error(codes.InvalidArgument, err.Error())
			}
		}
		if inheritedCPU != "" || inheritedMem != "" {
			intent.SourceLimits = &pb.ComputeResourceProfile{Cpu: inheritedCPU, Memory: inheritedMem}
		}
	}
	return intent, nil
}

// Preserve omission in the intent hash. CanonicalizeBytes serializes the
// numeric value in the requested format even if String cached the input.
func canonicalOverrideQuantity(value string, format resource.Format) (string, error) {
	if value == "" {
		return "", nil
	}
	q, err := resource.ParseQuantity(value)
	if err != nil {
		return "", err
	}
	q.Format = format
	number, suffix := q.CanonicalizeBytes(nil)
	return string(number) + string(suffix), nil
}

func (s *Server) resolveRootfsSource(ctx context.Context, req *pb.CreateSandboxRequest, in *pb.CreateRootfsSandboxRequest) (string, *pb.ComputeResourceProfile, createAffinityHint, error) {
	var ref, sum, native string
	hint := createAffinityHint{resolved: true}
	defaults := in.GetSourceLimits()
	var err error
	switch {
	case in.GetSnapshotName() != "":
		var affinity placement.FastletAffinity
		ref, sum, native, defaults, affinity, err = s.resolveRootfsSnapshotSource(ctx, req.Namespace, in.GetSnapshotName(), defaults)
		if err != nil {
			return "", nil, createAffinityHint{}, err
		}
		hint = createAffinityHint{
			resolved:              true,
			affinity:              affinity,
			sourceSnapshotName:    in.GetSnapshotName(),
			matchedActiveSnapshot: in.GetSnapshotName(),
		}
	case in.GetTemplateName() != "":
		var tmpl api.SandboxTemplate
		if err := s.K8sClient.Get(ctx, client.ObjectKey{Namespace: req.Namespace, Name: in.GetTemplateName()}, &tmpl); err != nil {
			return "", nil, createAffinityHint{}, grpcKubernetesError(err)
		}
		if tmpl.Status.Phase != api.SandboxTemplatePhaseSucceeded || tmpl.Status.Mode != api.SandboxSnapshotModeRootfsOnly || !tmpl.DeletionTimestamp.IsZero() {
			return "", nil, createAffinityHint{}, status.Error(codes.InvalidArgument, "source must be a ready RootfsOnly template")
		}
		ref, sum, native = tmpl.Status.ManifestRef, tmpl.Status.ArtifactDigest, tmpl.Spec.Image
		if tmpl.Spec.IndexKey != "" {
			native = tmpl.Spec.IndexKey
		}
		defaults = &pb.ComputeResourceProfile{Cpu: tmpl.Spec.Machine.VCPU, Memory: tmpl.Spec.Machine.Memory}
	case in.GetArtifact() != nil:
		artifact := in.GetArtifact()
		ref = strings.TrimSpace(artifact.GetManifestRef())
		sum = strings.ToLower(strings.TrimSpace(artifact.GetArtifactDigest()))
		decoded, decodeErr := hex.DecodeString(sum)
		if decodeErr != nil || len(decoded) != 32 {
			return "", nil, createAffinityHint{}, status.Error(codes.InvalidArgument, "artifact.artifact_digest must be a 64-character hex sha256")
		}
		if strings.HasPrefix(ref, "s3://") && strings.TrimPrefix(ref, "s3://") != "" &&
			!strings.HasPrefix(req.Image, ocitemplate.Prefix) && !strings.HasPrefix(req.Image, "s3://") {
			native = req.Image
		}
		hint = createAffinityHint{resolved: false}
	default:
		return "", nil, createAffinityHint{}, status.Error(codes.InvalidArgument, "snapshot_name, template_name, or artifact required")
	}
	decoded, err := hex.DecodeString(sum)
	if err != nil || len(decoded) != 32 {
		return "", nil, createAffinityHint{}, status.Error(codes.FailedPrecondition, "source has no valid artifact digest")
	}
	if strings.HasPrefix(ref, ocitemplate.Prefix) {
		if ref != req.Image || ocitemplate.ValidateDigestReference(ref, sum) != nil {
			return "", nil, createAffinityHint{}, status.Error(codes.InvalidArgument, "source OCI identity mismatch")
		}
	} else if !strings.HasPrefix(ref, "s3://") || native != req.Image {
		return "", nil, createAffinityHint{}, status.Error(codes.InvalidArgument, "source native identity mismatch")
	}
	return sum, defaults, hint, nil
}

func (s *Server) resolveRootfsSnapshotSource(ctx context.Context, namespace, snapshotName string, defaults *pb.ComputeResourceProfile) (string, string, string, *pb.ComputeResourceProfile, placement.FastletAffinity, error) {
	var snap api.SandboxSnapshot
	if err := s.K8sClient.Get(ctx, client.ObjectKey{Namespace: namespace, Name: snapshotName}, &snap); err != nil {
		return "", "", "", nil, placement.FastletAffinity{}, grpcKubernetesError(err)
	}
	if snap.Status.Mode != api.SandboxSnapshotModeRootfsOnly || !snap.DeletionTimestamp.IsZero() {
		return "", "", "", nil, placement.FastletAffinity{}, status.Error(codes.InvalidArgument, "source must be a ready RootfsOnly snapshot")
	}
	affinity, err := rootfsSnapshotAffinity(&snap)
	if err != nil {
		return "", "", "", nil, placement.FastletAffinity{}, err
	}
	if recorded := snap.Status.ResourceLimits; recorded != nil {
		defaults = &pb.ComputeResourceProfile{Cpu: recorded.CPU, Memory: recorded.Memory}
	}
	return snap.Status.ManifestRef, snap.Status.ArtifactDigest, snap.Spec.TemplateName, defaults, affinity, nil
}

func rootfsSnapshotAffinity(snap *api.SandboxSnapshot) (placement.FastletAffinity, error) {
	switch snap.Status.Phase {
	case api.SandboxSnapshotPhaseSucceeded:
		if triggered := snap.Status.Triggered; triggered != nil && triggered.FastletName != "" && triggered.FastletPodUID != "" {
			return placement.FastletAffinity{
				Mode:        placement.AffinityPreferred,
				FastletName: triggered.FastletName,
				PodUID:      triggered.FastletPodUID,
			}, nil
		}
		return placement.FastletAffinity{}, nil
	case api.SandboxSnapshotPhasePublishing:
		if !snap.Status.LocalConsumable {
			return placement.FastletAffinity{}, status.Error(codes.InvalidArgument, "source must be a ready RootfsOnly snapshot")
		}
		triggered := snap.Status.Triggered
		if triggered == nil || triggered.FastletName == "" || triggered.FastletPodUID == "" {
			return placement.FastletAffinity{}, status.Error(codes.FailedPrecondition, "publishing snapshot is missing producing fastlet placement")
		}
		return placement.FastletAffinity{
			Mode:        placement.AffinityRequired,
			FastletName: triggered.FastletName,
			PodUID:      triggered.FastletPodUID,
		}, nil
	default:
		return placement.FastletAffinity{}, status.Error(codes.InvalidArgument, "source must be a ready RootfsOnly snapshot")
	}
}

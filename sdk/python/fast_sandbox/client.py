from __future__ import annotations

from typing import Iterable, Mapping, Optional

import grpc

from .proto import fastpath_pb2, fastpath_pb2_grpc
from .route import EndpointResolver, ResolvedRoute
from .sandbox import Sandbox
from .telemetry import grpc_metadata


class Client:
    def __init__(
        self,
        endpoint: str = "localhost:9090",
        namespace: str = "fast-sandbox",
        *,
        proxy_endpoint: str = "",
        channel: Optional[grpc.Channel] = None,
        credentials: Optional[grpc.ChannelCredentials] = None,
        auth_enabled: bool = False,
        stub=None,
    ):
        self.endpoint = endpoint
        self.namespace = namespace
        self._owns_channel = channel is None and stub is None
        if self._owns_channel:
            if credentials is not None:
                self._channel = grpc.secure_channel(endpoint, credentials)
            elif auth_enabled:
                raise ValueError("FastPath requires TLS channel credentials with caller authentication")
            else:
                self._channel = grpc.insecure_channel(endpoint)
        else:
            self._channel = channel
        self._stub = stub or fastpath_pb2_grpc.FastPathServiceStub(self._channel)
        self._resolver = EndpointResolver(self._stub, namespace, proxy_endpoint)

    @property
    def stub(self):
        return self._stub

    def create(
        self,
        name: str,
        image: str,
        pool: str = "default-pool",
        command: Optional[Iterable[str]] = None,
        args: Optional[Iterable[str]] = None,
        envs: Optional[Mapping[str, str]] = None,
        working_dir: str = "",
        namespace: Optional[str] = None,
        request_id: Optional[str] = None,
        expires_at_unix_seconds: int = 0,
        metadata: Optional[Mapping[str, str]] = None,
        failure_policy: str = "Manual",
        recovery_timeout_seconds: int = 60,
        action_bindings: Optional[Iterable[tuple[str, str]]] = None,
        completion: str = "Ready",
        cpu_limit: str = "",
        memory_limit: str = "",
        paused_retention: Optional[int | str] = None,
    ) -> Sandbox:
        selected_namespace = namespace or self.namespace
        selected_request_id = request_id or name
        if selected_request_id != name:
            raise ValueError("request_id must equal the sandbox name")
        if bool(cpu_limit) != bool(memory_limit):
            raise ValueError("cpu_limit and memory_limit must be set together")
        request = fastpath_pb2.CreateSandboxRequest(
            request_id=selected_request_id,
            namespace=selected_namespace,
            image=image,
            pool_ref=pool,
            command=list(command or []), args=list(args or []),
            envs=dict(envs or {}), working_dir=working_dir,
            expires_at_unix_seconds=expires_at_unix_seconds,
            metadata=dict(metadata or {}),
            failure_policy=_failure_policy(failure_policy),
            recovery_timeout_seconds=recovery_timeout_seconds,
            action_bindings=_action_bindings(action_bindings or []),
            completion=_create_completion(completion),
        )
        if cpu_limit:
            request.resources.limits.cpu = cpu_limit
            request.resources.limits.memory = memory_limit
        if paused_retention is not None:
            request.paused_retention.CopyFrom(_paused_retention(paused_retention))
        response = self._stub.CreateSandbox(
            request,
            metadata=grpc_metadata(),
        )
        return Sandbox(
            client=self, name=response.sandbox.identity.name or name,
            sandbox_uid=response.sandbox.identity.uid,
            namespace=selected_namespace,
            generation=response.generation,
            info=response.sandbox,
        )

    def get(self, name: str, namespace: Optional[str] = None) -> Sandbox:
        selected_namespace = namespace or self.namespace
        response = self._stub.GetSandbox(
            fastpath_pb2.GetSandboxRequest(
                sandbox=_sandbox_reference(name, selected_namespace),
            ),
            metadata=grpc_metadata(),
        )
        return Sandbox(
            client=self, name=response.sandbox.identity.name or name,
            sandbox_uid=response.sandbox.identity.uid, namespace=selected_namespace,
            generation=response.generation, info=response.sandbox,
        )

    def delete(self, name: str, namespace: Optional[str] = None, *, expected_uid: str = "") -> bool:
        response = self._stub.DeleteSandbox(
            fastpath_pb2.DeleteRequest(
                sandbox=_sandbox_reference(name, namespace or self.namespace, expected_uid)
            ),
            metadata=grpc_metadata(),
        )
        return response is not None

    def pause(
        self,
        name: str,
        namespace: Optional[str] = None,
        *,
        request_id: str = "",
        expected_uid: str = "",
        expected_generation: int = 0,
        optimize: bool = False,
    ):
        return self._stub.PauseSandbox(
            fastpath_pb2.PauseSandboxRequest(
                request_id=request_id,
                sandbox=_sandbox_reference(name, namespace or self.namespace, expected_uid),
                expected_generation=expected_generation,
                optimize=optimize,
            ),
            metadata=grpc_metadata(),
        )

    def resume(
        self,
        name: str,
        namespace: Optional[str] = None,
        *,
        request_id: str = "",
        expected_uid: str = "",
        expected_generation: int = 0,
        expected_checkpoint_id: str = "",
        expires_at_unix_seconds: Optional[int] = None,
    ):
        kwargs = {
            "request_id": request_id,
            "sandbox": _sandbox_reference(name, namespace or self.namespace, expected_uid),
            "expected_generation": expected_generation,
            "expected_checkpoint_id": expected_checkpoint_id,
        }
        if expires_at_unix_seconds is not None:
            kwargs["expires_at_unix_seconds"] = expires_at_unix_seconds
        return self._stub.ResumeSandbox(
            fastpath_pb2.ResumeSandboxRequest(**kwargs),
            metadata=grpc_metadata(),
        )

    def replace_action_bindings(
        self,
        name: str,
        action_bindings: Iterable[tuple[str, str]],
        namespace: Optional[str] = None,
        *,
        expected_generation: int = 0,
        expected_uid: str = "",
    ):
        """Atomically replace the complete ordered Action Binding list."""
        return self._stub.UpdateSandbox(
            fastpath_pb2.UpdateSandboxRequest(
                sandbox=_sandbox_reference(name, namespace or self.namespace, expected_uid),
                expected_generation=expected_generation,
                action_bindings=fastpath_pb2.ReplaceActionBindings(
                    items=_action_bindings(action_bindings),
                ),
            ),
            metadata=grpc_metadata(),
        )

    def set_paused_retention(
        self,
        name: str,
        paused_retention: int | str,
        namespace: Optional[str] = None,
        *,
        expected_generation: int = 0,
        expected_uid: str = "",
    ):
        """Update the paused checkpoint retention policy on an existing Sandbox."""
        return self._stub.UpdateSandbox(
            fastpath_pb2.UpdateSandboxRequest(
                sandbox=_sandbox_reference(name, namespace or self.namespace, expected_uid),
                expected_generation=expected_generation,
                paused_retention=_paused_retention(paused_retention),
            ),
            metadata=grpc_metadata(),
        )

    def resolve_endpoint(
        self,
        name: str,
        target_port: int,
        namespace: Optional[str] = None,
    ) -> ResolvedRoute:
        """Return a transparent raw user-port route.

        Ports reserved by Pool Infra Components must be resolved by name.
        """
        return self._resolver.resolve_port(name, target_port, namespace or self.namespace)

    def resolve_component(
        self,
        name: str,
        component_name: str,
        namespace: Optional[str] = None,
    ) -> ResolvedRoute:
        """Resolve one named component if its Fastlet-local route is Ready."""
        return self._resolver.resolve_component(
            name,
            component_name,
            namespace or self.namespace,
        )

    def close(self) -> None:
        if self._owns_channel and self._channel is not None:
            self._channel.close()

    def __enter__(self) -> "Client":
        return self

    def __exit__(self, *_args) -> None:
        self.close()


def _failure_policy(value: str) -> int:
    normalized = value.replace("-", "").replace("_", "").lower()
    if normalized == "manual":
        return fastpath_pb2.MANUAL
    if normalized in {"auto", "autorecreate"}:
        return fastpath_pb2.AUTO_RECREATE
    raise ValueError("failure_policy must be Manual or AutoRecreate")


def _create_completion(value: str) -> int:
    normalized = value.replace("-", "").replace("_", "").lower()
    if normalized == "ready":
        return fastpath_pb2.CREATE_COMPLETION_READY
    if normalized == "runtimeready":
        return fastpath_pb2.CREATE_COMPLETION_RUNTIME_READY
    raise ValueError("completion must be Ready or RuntimeReady")


def _paused_retention(value: int | str):
    if isinstance(value, bool):
        raise ValueError("paused_retention must be a positive integer (seconds) or 'unlimited'")
    if isinstance(value, str):
        if value.strip().lower() == "unlimited":
            return fastpath_pb2.PausedRetentionPolicy(
                mode=fastpath_pb2.PAUSED_RETENTION_MODE_UNLIMITED,
            )
        raise ValueError("paused_retention string must be 'unlimited'")
    if isinstance(value, int) and value > 0:
        return fastpath_pb2.PausedRetentionPolicy(
            mode=fastpath_pb2.PAUSED_RETENTION_MODE_DURATION,
            duration_seconds=value,
        )
    raise ValueError("paused_retention must be a positive integer (seconds) or 'unlimited'")


def _sandbox_reference(name: str, namespace: str, expected_uid: str = ""):
    return fastpath_pb2.SandboxReference(
        namespaced_name=fastpath_pb2.NamespacedName(namespace=namespace, name=name),
        expected_uid=expected_uid,
    )


def _action_bindings(values: Iterable[tuple]):
    result = []
    for item in values:
        if len(item) == 2:
            handler, value = item
            sensitive = ""
        elif len(item) == 3:
            handler, value, sensitive = item
        else:
            raise TypeError("Action Binding must be a (handler, input) or (handler, input, sensitive_input) tuple")
        if not isinstance(value, str) or not isinstance(sensitive, str):
            raise TypeError("Action Binding input and sensitive_input must be opaque strings")
        binding = fastpath_pb2.ActionBinding(handler=handler, input=value)
        if sensitive:
            binding.sensitive_input = sensitive
        result.append(binding)
    return result

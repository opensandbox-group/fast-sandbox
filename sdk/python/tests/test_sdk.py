from __future__ import annotations

import unittest
from unittest import mock

from fast_sandbox import Client
from fast_sandbox import telemetry
from fast_sandbox.proto import fastpath_pb2


class FakeFastPathStub:
    def __init__(self):
        self.create_request = None
        self.delete_requests = []
        self.pause_requests = []
        self.resume_requests = []
        self.resolve_requests = []
        self.update_requests = []
        self.metadata = []

    def CreateSandbox(self, request, metadata=()):
        self.metadata.append(tuple(metadata))
        self.create_request = request
        return fastpath_pb2.CreateSandboxResponse(
            sandbox=fastpath_pb2.SandboxInfo(
                identity=fastpath_pb2.SandboxIdentity(
                    uid="uid-a", name=request.request_id, namespace=request.namespace
                ),
                runtime=fastpath_pb2.RuntimeInfo(state=fastpath_pb2.RUNTIME_STATE_READY),
                ready=True,
            ),
            generation=1,
            completion=request.completion,
        )

    def GetSandbox(self, request, metadata=()):
        self.metadata.append(tuple(metadata))
        return fastpath_pb2.GetSandboxResponse(
            sandbox=fastpath_pb2.SandboxInfo(
                identity=fastpath_pb2.SandboxIdentity(
                    uid="uid-a",
                    name=request.sandbox.namespaced_name.name,
                    namespace=request.sandbox.namespaced_name.namespace,
                )
            ),
            generation=1,
        )

    def DeleteSandbox(self, request, metadata=()):
        self.metadata.append(tuple(metadata))
        self.delete_requests.append(request)
        return fastpath_pb2.DeleteResponse()

    def PauseSandbox(self, request, metadata=()):
        self.metadata.append(tuple(metadata))
        self.pause_requests.append(request)
        return fastpath_pb2.PauseSandboxResponse(
            sandbox=fastpath_pb2.SandboxInfo(
                identity=fastpath_pb2.SandboxIdentity(
                    uid="uid-a",
                    name=request.sandbox.namespaced_name.name,
                    namespace=request.sandbox.namespaced_name.namespace,
                ),
                state=fastpath_pb2.SANDBOX_STATE_PAUSED,
                runtime=fastpath_pb2.RuntimeInfo(state=fastpath_pb2.RUNTIME_STATE_PAUSED),
                paused_expires_at_unix_seconds=1800000000,
            ),
            generation=2,
        )

    def ResumeSandbox(self, request, metadata=()):
        self.metadata.append(tuple(metadata))
        self.resume_requests.append(request)
        return fastpath_pb2.ResumeSandboxResponse(
            sandbox=fastpath_pb2.SandboxInfo(
                identity=fastpath_pb2.SandboxIdentity(
                    uid="uid-a",
                    name=request.sandbox.namespaced_name.name,
                    namespace=request.sandbox.namespaced_name.namespace,
                ),
                state=fastpath_pb2.SANDBOX_STATE_RUNNING,
                runtime=fastpath_pb2.RuntimeInfo(state=fastpath_pb2.RUNTIME_STATE_RESUMING),
                expires_at_unix_seconds=request.expires_at_unix_seconds if request.HasField("expires_at_unix_seconds") else 1790001800,
            ),
            generation=3,
        )

    def UpdateSandbox(self, request, metadata=()):
        self.metadata.append(tuple(metadata))
        self.update_requests.append(request)
        return fastpath_pb2.UpdateSandboxResponse(
            sandbox=fastpath_pb2.SandboxIdentity(
                uid="uid-a", name=request.sandbox.namespaced_name.name
            ),
            committed_generation=2,
        )

    def ResolveEndpoint(self, request, metadata=()):
        self.metadata.append(tuple(metadata))
        self.resolve_requests.append(request)
        component_name = request.target.component_name
        port = request.target.port or 44772
        if component_name:
            path = f"/v2/sandboxes/uid-a/components/{component_name}"
        else:
            path = f"/v2/sandboxes/uid-a/ports/{port}"
        return fastpath_pb2.ResolveEndpointResponse(
            sandbox_uid="uid-a",
            endpoint=fastpath_pb2.ResolvedEndpoint(
                component_name=component_name,
                protocol="HTTP",
                port=port,
            ),
            proxy_endpoint=f"http://sandbox-proxy.svc{path}",
            required_headers={
                "X-Fast-Sandbox-Route-Credential": "route-token"
            },
            route_generation=4,
        )


class SDKTest(unittest.TestCase):
    def setUp(self):
        self.stub = FakeFastPathStub()
        self.client = Client(
            namespace="tenant-a",
            proxy_endpoint="http://proxy.test:18080/prefix",
            stub=self.stub,
        )

    def test_default_transport_uses_insecure_channel_when_auth_disabled(self):
        with mock.patch("fast_sandbox.client.grpc.insecure_channel") as insecure:
            client = Client()
            insecure.assert_called_once_with("localhost:9090")
            client.close()

    def test_auth_enabled_requires_authenticated_tls_credentials(self):
        with mock.patch("fast_sandbox.client.grpc.insecure_channel") as insecure:
            with self.assertRaisesRegex(ValueError, "TLS channel credentials"):
                Client(auth_enabled=True)
            insecure.assert_not_called()

    def test_explicit_credentials_use_secure_channel(self):
        credentials = object()
        with mock.patch("fast_sandbox.client.grpc.secure_channel") as secure:
            client = Client(credentials=credentials)
            secure.assert_called_once_with("localhost:9090", credentials)
            client.close()

    def test_create_sends_atomic_initial_intent(self):
        sandbox = self.client.create(
            "sandbox-a",
            "alpine",
            command=["sleep", "60"],
            expires_at_unix_seconds=1785373200,
            metadata={"owner": "team-a"},
            failure_policy="AutoRecreate",
            recovery_timeout_seconds=120,
            action_bindings=[("egress", '{"policy":{"defaultAction":"deny"}}')],
            cpu_limit="2",
            memory_limit="6Gi",
        )
        self.assertEqual("sandbox-a", sandbox.name)
        request = self.stub.create_request
        self.assertEqual("sandbox-a", request.request_id)
        self.assertEqual("tenant-a", request.namespace)
        self.assertEqual(1785373200, request.expires_at_unix_seconds)
        self.assertEqual({"owner": "team-a"}, dict(request.metadata))
        self.assertEqual(fastpath_pb2.AUTO_RECREATE, request.failure_policy)
        self.assertEqual(120, request.recovery_timeout_seconds)
        self.assertEqual("egress", request.action_bindings[0].handler)
        self.assertEqual(
            '{"policy":{"defaultAction":"deny"}}',
            request.action_bindings[0].input,
        )
        self.assertEqual(fastpath_pb2.CREATE_COMPLETION_READY, request.completion)
        self.assertEqual("2", request.resources.limits.cpu)
        self.assertEqual("6Gi", request.resources.limits.memory)

    def test_create_resource_limits_must_be_set_together(self):
        with self.assertRaisesRegex(ValueError, "must be set together"):
            self.client.create("sandbox-a", "alpine", cpu_limit="1")

    def test_atomic_ordered_action_binding_replace(self):
        sandbox = self.client.get("sandbox-a")
        sandbox.replace_action_bindings(
            [("audit", "enabled: true"), ("egress", "null")]
        )
        request = self.stub.update_requests[-1]
        self.assertEqual(1, request.expected_generation)
        self.assertEqual(
            ["audit", "egress"],
            [item.handler for item in request.action_bindings.items],
        )
        self.assertEqual("null", request.action_bindings.items[1].input)
        self.assertEqual(2, sandbox.generation)

    def test_create_accepts_3_tuple_action_binding_and_replace_rejects_it(self):
        self.client.create(
            "sandbox-secret",
            "alpine",
            action_bindings=[("bootstrap", "pub", "secret-token")],
        )
        binding = self.stub.create_request.action_bindings[0]
        self.assertEqual("bootstrap", binding.handler)
        self.assertEqual("pub", binding.input)
        self.assertEqual("secret-token", binding.sensitive_input)

        sandbox = self.client.get("sandbox-secret")
        with self.assertRaisesRegex(ValueError, "sensitive_input"):
            sandbox.replace_action_bindings([("bootstrap", "pub", "secret-token")])
        self.client.replace_action_bindings(
            "sandbox-secret", [("bootstrap", "pub", "")]
        )
        replaced = self.stub.update_requests[-1].action_bindings.items[0]
        self.assertEqual("bootstrap", replaced.handler)
        self.assertEqual("pub", replaced.input)
        self.assertEqual("", replaced.sensitive_input)

    def test_sandbox_methods_fence_replacement_uid(self):
        sandbox = self.client.get("sandbox-a")
        self.assertTrue(sandbox.delete())
        request = self.stub.delete_requests[-1]
        self.assertEqual("sandbox-a", request.sandbox.namespaced_name.name)
        self.assertEqual("uid-a", request.sandbox.expected_uid)

    def test_action_input_must_be_an_opaque_string(self):
        with self.assertRaises(TypeError):
            self.client.create(
                "sandbox-a",
                "alpine",
                action_bindings=[("egress", {"policy": "deny"})],
            )

    def test_named_component_preserves_route_path(self):
        route = self.client.get("sandbox-a").resolve_component("execd")
        self.assertEqual(
            "http://proxy.test:18080/prefix/v2/sandboxes/uid-a/components/execd",
            route.endpoint,
        )
        self.assertEqual(
            "route-token",
            route.headers["X-Fast-Sandbox-Route-Credential"],
        )
        request = self.stub.resolve_requests[-1]
        self.assertEqual("execd", request.target.component_name)
        self.assertEqual("tenant-a", request.sandbox.namespaced_name.namespace)
        self.assertEqual(
            "http://proxy.test:18080/prefix/v2/sandboxes/uid-a/components/execd/",
            route.url(""),
        )

    def test_route_url_encodes_component_path(self):
        route = self.client.get("sandbox-a").resolve_component("execd")

        self.assertEqual(
            f"{route.endpoint}/reports/Week%20%232%20notes.txt?view=full+page",
            route.url("/reports/Week #2%20notes.txt", {"view": "full page"}),
        )

    def test_route_url_preserves_only_valid_percent_escapes(self):
        route = self.client.get("sandbox-a").resolve_component("execd")
        for path, expected in (
            ("/reports/100% done.txt", "/reports/100%25%20done.txt"),
            ("/reports/50%_off.txt", "/reports/50%25_off.txt"),
            ("/a%2Fb%2fc?%", "/a%2Fb%2fc%3F%25"),
            ("/%2G/%2", "/%252G/%252"),
        ):
            with self.subTest(path=path):
                self.assertEqual(
                    f"{route.endpoint}{expected}?view=full",
                    route.url(path, {"view": "full"}),
                )

    def test_raw_port_does_not_claim_component_readiness(self):
        route = self.client.resolve_endpoint("sandbox-a", 8080)
        self.assertEqual(8080, route.resolved_port)
        request = self.stub.resolve_requests[-1]
        self.assertEqual(8080, request.target.port)

    def test_optional_opentelemetry_context_reaches_grpc(self):
        def inject(carrier):
            carrier["traceparent"] = (
                "00-4bf92f3577b34da6a3ce929d0e0e4736-"
                "00f067aa0ba902b7-01"
            )

        with mock.patch.object(telemetry, "_otel_inject", inject):
            self.client.create("sandbox-a", "alpine")
            self.client.get("sandbox-a").resolve_component("execd")

        self.assertTrue(
            all(("traceparent", mock.ANY) in metadata for metadata in self.stub.metadata)
        )

    def test_paused_retention_and_resume_deadline_forwarding(self):
        sandbox = self.client.create("sandbox-ret", "alpine", paused_retention=86400)
        self.assertEqual(
            fastpath_pb2.PAUSED_RETENTION_MODE_DURATION,
            self.stub.create_request.paused_retention.mode,
        )
        self.assertEqual(86400, self.stub.create_request.paused_retention.duration_seconds)

        self.client.create("sandbox-unlim", "alpine", paused_retention="unlimited")
        self.assertEqual(
            fastpath_pb2.PAUSED_RETENTION_MODE_UNLIMITED,
            self.stub.create_request.paused_retention.mode,
        )
        self.assertEqual(0, self.stub.create_request.paused_retention.duration_seconds)

        with self.assertRaises(ValueError):
            self.client.create("sandbox-bad", "alpine", paused_retention=0)

        sandbox.pause(request_id="pause-1")
        self.assertEqual("pause-1", self.stub.pause_requests[-1].request_id)
        self.assertFalse(self.stub.pause_requests[-1].optimize)

        sandbox.pause(request_id="pause-opt", optimize=True)
        self.assertEqual("pause-opt", self.stub.pause_requests[-1].request_id)
        self.assertTrue(self.stub.pause_requests[-1].optimize)

        sandbox.resume(request_id="resume-1", expected_checkpoint_id="ckpt-1", expires_at_unix_seconds=1800003600)
        resume_req = self.stub.resume_requests[-1]
        self.assertTrue(resume_req.HasField("expires_at_unix_seconds"))
        self.assertEqual(1800003600, resume_req.expires_at_unix_seconds)
        self.assertEqual("ckpt-1", resume_req.expected_checkpoint_id)

        sandbox.resume(request_id="resume-2")
        self.assertFalse(self.stub.resume_requests[-1].HasField("expires_at_unix_seconds"))


if __name__ == "__main__":
    unittest.main()

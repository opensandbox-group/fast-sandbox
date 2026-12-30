# All-in-one control plane

This overlay runs a co-located `fast-sandbox-controller` Deployment with
`--role=all` and Active-Standby leader election (`--leader-elect=true` by
default). All replicas keep informer caches and Fastlet heartbeats warm so
`/readyz` stays green during `RollingUpdate`, while only the elected Leader runs
the CRD reconcilers, binds `:9090` for the FastPath gRPC API, and advertises
`fast-sandbox.io/leader: "true"` for `Service/fast-sandbox-fastpath` routing.

It intentionally removes the separate FastPath Deployment, HPA, and PDB. By
default it renders `replicas: 1` (plus the public development route key from
`config/dev`) so single-node local clusters work out of the box:

```bash
kubectl apply -k config/all-in-one
```

Scale to 2–3 replicas for Active-Standby control-plane HA without changing flags
or `Service` selectors:

```bash
kubectl -n fast-sandbox-system scale deployment/fast-sandbox-controller --replicas=3
```

For production Active-Standby deployments, replace `fast-sandbox-route-keys`
with a key pair managed by your secret manager (do not use the sample key from
`config/dev`). Clusters that need horizontal multi-active FastPath RPC scale-out
beyond a single active Leader should use `config/default`; see
`docs/guides/deployment.md` for zero-downtime online migration between
`--role=all` and split-role topologies.

Kustomize delete patches remove split-role objects from the rendered manifest;
plain `kubectl apply` does not prune matching objects left by an earlier
`config/default` installation. When switching between topologies, follow the
staged cutover in `docs/guides/deployment.md` and explicitly delete retired
FastPath Deployment/HPA/PDB resources rather than using broad `--prune` flags.

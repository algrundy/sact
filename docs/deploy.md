# Deploy a Sact service

For the resource-free Linux host-process acceptance slice, see
[Local deployment](local-deployment.md). The procedure below is the production
k3s path and has separate infrastructure requirements.

Sact services run as native processes. A Valang `system` with `lane: service`
causes Valled to render one k3s Deployment per runner: Vworker plus the native
service in the same pod. The two containers share a mounted runtime token, and
the request authenticator checks the deployment identity;
Vworker calls the service on localhost. Kubernetes readiness requires both
containers. This path is separate from Vact's signed WASM release path.

## 1. Prove the service locally

From the Sact root:

First copy each needed `runners/{vreader,vwriter}/resources/*.example.json`
template to its gitignored `.json` counterpart and set local development
credentials. Then run:

```sh
cargo test -p vreader -p vwriter
cargo run --locked -p vreader -- check-config \
  --config runners/vreader/config.json --resources runners/vreader/resources
cargo run --locked -p vwriter -- check-config \
  --config runners/vwriter/config.json --resources runners/vwriter/resources
```

`check-config` should fail if a named connection cannot be resolved. The example runner
configurations are local mirrors, **not** deployment manifests: Valled mounts
the deployed configuration at `/run/valle/config/service.json` and decrypted
resources at `/run/valle/resources`. Both binaries' `serve` path loads a mounted
token; local requests need that token and the configured binding.

## 2. Prepare a deployable revision

For each service:

1. Build an OCI image that contains its binary and runs as UID/GID `10001`.
   Publish it to a registry reachable from k3s and record its **digest-pinned**
   reference. Vreader and Vwriter do not yet have checked-in Containerfiles or
   image publish scripts; those are prerequisite work, not an existing command.
2. Create a `NativeServiceDescriptor` with that image digest, `serve` startup,
   the matching HTTP port (`8081` for the example Vreader, `8080` for the
   example Vwriter), `/health/live`, `/health/ready`, accepted/emitted
   contracts, a configuration-schema `ObjectRef`, and required resource kinds.
   The typed shape is in Valle Core's `services`; a working service-lane Valang
   example is in `valle/crates/valled/src/tests/k3s_test.rs` (`fact-store`).
   Put the service-specific `bindings` or `upload` configuration in the
   system's Valang `with` block; Valled supplies the runtime and deployment
   fields around it.
3. Feed the descriptor array to Valled as
   `VALLED_NATIVE_SERVICE_DESCRIPTORS_JSON`. This environment adapter is the
   current native-service registry. Sact has no Vact-style signed native
   release/publish command yet; the Vux Systems list is read-only.
4. Provide `VALLED_SERVICE_RESOURCES_FILE`,
   `VALLED_SERVICE_RECIPIENT_KEY_ID`, and
   `VALLED_SERVICE_RECIPIENT_KEYS_JSON` together. Valled rejects a
   credentialed service when this sealing pipeline is absent or incomplete.
   Put the matching private age identity, service token, and descriptor keys
   into the k3s runtime Secret named by `VALLE_RUNTIME_SECRET`; provide object
   store credentials through the Secret named by `VALLE_MINIO_SECRET`. Keep
   credentials out of descriptors, Valang, and ConfigMaps.

The descriptor's image, configuration schema, contracts, and resource kinds
must match what the binary actually supports. Pinning the image and schema is
part of the release, not an operator-supplied request option.

## 3. Submit and observe

Start Valled with cluster access, PostgreSQL, NATS, object store, an accessible
Vworker image, and the descriptor/resource settings above. Submit a world
whose service system `uses` the exact descriptor ID and version, with
`lane: service`. From the Valle root:

```sh
target/debug/valled submit --file <world.val> \
  --idempotency-key "service-deploy-$(date +%s)" --wait-seconds 120
target/debug/valled status --submission-id <submission-uuid>
kubectl -n valle get deployments,pods,configmaps -l app.kubernetes.io/managed-by=valled
```

Pass: the submission is `compiled`, the service runner is healthy, and every
pod has both `vworker` and `service` ready. A failed image pull, missing
resource, invalid configuration, or failed readiness probe must make the
candidate fail instead of appearing healthy. `valled reconcile --world-id
<world-id>` forces an immediate comparison; the daemon does this periodically
(`VALLED_RECONCILIATION_INTERVAL_SECONDS`, default 30). Kubernetes replaces a
dead pod. Valled restores the rendered Deployment and its stored desired
replica count. Use the Valang replica policy's baseline of **one** for the
first Vreader/Vwriter smoke test; there is no load-driven scaler or public
`valled scale` command yet.

## 4. Document-path acceptance gate

Do these as separate, observable checks:

1. **Deployment:** the component runner and Vreader/Vwriter service runners
   become healthy. Kill one test pod and see Kubernetes replace it; do not
   change the live replica count by hand to simulate Valled scaling.
2. **Ingress:** upload one small document, receive a durable immutable
   `ObjectRef`, and verify the bytes survive a restart. This requires VAPI to
   call Vwriter's upload API, using scoped authentication and a stable
   in-cluster address. Valled currently renders no Kubernetes `Service` for
   external callers, and its generated native configuration binds the HTTP
   listener to `127.0.0.1` inside the pod. Both must change for VAPI access;
   VAPI upload remains a development stub. This gate is **not passing yet**.
3. **Dispatch:** schedule a world system using the stored `ObjectRef` and
   observe a dispatch and a terminal receipt or explicit error. `valled
   schedule --file <work.json>` accepts a `TypedObjectRef`; see
   `valle/crates/valled/examples/local-csv-work.json`. This does not require a
   fact result. A receipt passes this gate; an explicit error is useful
   evidence of the next break, not a pass. PDF text extraction/OCR and
   downstream fact writing are later gates.

Vreader already supports MinIO object reads and a pinned facts query for
ClickHouse/PostgreSQL. Vwriter's MinIO upload path exists; its ClickHouse and
PostgreSQL batch adapters are still pending. Do not make a successful upload
or a ready Vwriter pod stand in for a tested fact-write path.

The next small Valled change is a stable, revision-aware Kubernetes Service
endpoint for native services that VAPI must call, plus a listener and
authentication path that accept only authorized cross-pod traffic. Promotion
and undeploy must update the endpoint safely. Keep replica selection in the existing Valled/Kubernetes
loop: start at one, expose a bounded desired-replica update only when needed,
then test two replicas and retry/idempotency before automating scale decisions.

# Vreader

Vreader is Valle's replicated, policy-gated boundary for object and registered
database reads. Requests name a deployment-pinned binding and contract; they do
not provide endpoints, credentials, arbitrary SQL, buckets, or tables.

Large results remain in MinIO. A database adapter materializes a bounded page
as an immutable object and returns its `ObjectRef`. Direct downloads use scoped,
short-lived URLs after authorization.

The native runtime and MinIO object/download path are implemented. ClickHouse
and PostgreSQL query adapters, durable Snoop audit, and VGate authentication
remain.

## Configuration

Vreader is a native Sact service. It reads one configuration file and one
directory of mounted resources, exactly as described in
[`docs/native-service-contract.md`](../../../docs/native-service-contract.md).

```sh
cargo run -p vreader -- check-config \
  --config ./runners/vreader/config.json \
  --resources ./runners/vreader/resources

cargo run -p vreader -- serve \
  --config ./runners/vreader/config.json \
  --resources ./runners/vreader/resources
```

The service half of the configuration is `bindings`; the runtime owns everything
else. `ReaderPlan` remains the authoritative interpretation of that half.

## Transport

```text
GET  /health/live    process liveness, never touches a backend
GET  /health/ready   readiness, gating whether Valled sends this replica work
GET  /v1/info        safe service description; names no bucket, prefix, or credential
POST /v1/reads       execute a read through a pinned binding
POST /v1/downloads   authorize an immutable object and issue a scoped signed GET
```

MinIO bindings are wired during startup and readiness probes every configured
bucket. Object reads require an exact store, bucket, prefix, size, and
content-addressed digest route before Vreader signs a GET. The default
authenticator remains `DenyAllAuthenticator`, so a deployment that has not
configured a VGate-backed authenticator refuses every request rather than
failing open.

# Vwriter

Vwriter is Valle's replicated, policy-gated boundary for object publication and
bounded batch writes. It coordinates writes to MinIO, ClickHouse, and
PostgreSQL without becoming a generic database proxy or requiring bulk bytes to
flow through its HTTP/gRPC request bodies.

The native runtime and MinIO upload path are implemented. ClickHouse and
PostgreSQL batch adapters, durable Snoop audit, and VGate authentication remain.

## Responsibilities

Vwriter owns:

- scoped multipart upload sessions and presigned part URLs;
- quarantine, verification, physical-format inspection, and immutable object
  publication;
- deployment-pinned batch destinations;
- write idempotency and backend commit reconciliation;
- replica leases, bounded retries, and abandoned-upload cleanup;
- required security/lifecycle audit; and
- optional payload-free progress reporting.

Vwriter does not own:

- user login or Vux-facing presentation;
- world topology or deployment policy;
- semantic interpretation of documents;
- extractor or fact selection;
- arbitrary SQL supplied by callers; or
- MinIO, ClickHouse, or PostgreSQL credentials in deployment plans.

## Data paths

User uploads use Vwriter as a control plane:

```text
Vux -> VAPI -> Vwriter -> presigned multipart authority
Vux --------------------> MinIO (large byte path)
VAPI -> Vwriter -> finalize, verify, inspect, publish ObjectRef
```

Batch writes use immutable references:

```text
Vworker -> Vwriter(binding id, contract, ObjectRef)
Vwriter -> pinned adapter -> MinIO, ClickHouse, or PostgreSQL
```

A caller cannot provide a bucket, table, database URL, transform, or
credentials. It supplies a binding ID. The active WriterPlan resolves that
binding to the exact destination and permitted contract.

## Replication

Upload state is stored as small control objects under the configured MinIO
quarantine prefix, never in process memory. The public upload id is derived from
the authenticated principal, space, deployment, writer, and idempotency key.
Consequently, a retry sent to another replica resolves the same session, and
reuse of the key with different request data is rejected.

A create-if-absent terminal claim chooses either `complete` or `abort` across
all replicas. Repeating the winning action is safe for reconciliation; the
opposite action is refused. Completed data is published under its BLAKE3 digest,
so an ambiguous publication can be reconciled against the destination.

Batch work will use the shared JetStream consumer and backend idempotency rather
than adding a Vwriter-owned PostgreSQL database.

## Upload state machine

```text
preparing -> uploading -> finalizing -> complete
     |           |            |
     +-----------+------------+-> aborting -> aborted
                              |
                              +-> retry_pending -> finalizing
                              |
                              +-> reconciling -> complete | retry_pending
                              |
                              +-> failed
```

The session is exposed only after MinIO multipart creation and durable state
publication. A crash in the narrow interval between those operations can leave
an unreferenced multipart upload, so the bucket must have an incomplete-upload
lifecycle rule and Vwriter still needs a bounded abandoned-session reaper.

`finalizing` is protected by the immutable terminal claim. If multipart
completion returns an uncertain result, the adapter checks for the quarantine
object and resumes verification/publication when it is visible. An ambiguous
commit is never blindly treated as a failure.

Expired `preparing`, `uploading`, `finalizing`, and `aborting` sessions are
reaped in bounded pages. Aborting MinIO multipart state must be idempotent.

## Batch state machine

```text
pending -> running -> complete
             |
             +-> retry_pending -> running
             |
             +-> reconciling -> complete | retry_pending
             |
             +-> failed
```

JetStream redelivery will reclaim abandoned batch work. A backend timeout before
a known commit is retryable. A timeout that may have happened after commit
enters `reconciling`; the backend must query its idempotency/commit ledger before
any retry.

ClickHouse and PostgreSQL adapters must use a durable idempotency token or
ingestion ledger. At-least-once delivery must not become duplicate rows.

## Failure classes

- `retryable`: temporary availability, throttling, or a known pre-commit
  timeout; retry with bounded exponential backoff and jitter.
- `terminal`: invalid request, authorization failure, revoked binding, schema
  mismatch, permanent backend rejection, or exhausted attempts.
- `commit_unknown`: the write may be durable; reconcile by idempotency key
  before retrying.

Error values returned to callers contain safe codes and messages. Credentials,
raw SQL, signed object URLs, and user payloads remain out of errors, audit, and
progress.

## Progress and audit

Progress is optional and non-authoritative:

- `disabled`: no progress events;
- `lifecycle`: accepted, writing, verifying, committing, complete/failed; or
- `detailed`: lifecycle plus bounded byte/row counters.

Failure to publish progress cannot roll back a committed write. If enabled,
progress is delivered from the transactional outbox and may be coalesced.

Security and lifecycle audit is mandatory and separate. A state-changing
request must not be acknowledged as accepted unless its authoritative state and
required audit record are durable.

Progress and audit must never contain payloads, SQL, credentials, presigned
URLs, or sensitive configuration.

## Backend adapters

### MinIO

The ObjectUploadBackend owns multipart creation, presigning, completion,
incremental hashing, inspection, server-side promotion to an immutable key, and
cleanup. A separate MinIO BatchBackend publishes already-produced bounded
objects through a pinned bucket/prefix.

### ClickHouse

The ClickHouse BatchBackend receives an immutable object reference and a pinned
binding. It may execute a registered transform using ClickHouse's S3-compatible
reader. The adapter constructs SQL from the trusted plan/transform registry and
never executes caller-provided SQL.

### PostgreSQL

The PostgreSQL BatchBackend writes a bounded, contract-known batch through a
pinned schema/table binding. It must use parameterized statements or registered
copy plans. This application-data connection should be distinct from Vwriter's
coordination repository connection even if both happen to use PostgreSQL.

## Authentication and authorization

The transport authenticates external bearer tokens, mTLS identities, or signed
internal assertions and creates a WriteContext. Caller data must not be trusted
as an authoritative WriteContext.

WriterAuthorizer then checks:

- principal and space;
- deployment, where applicable;
- requested operation;
- binding and contract;
- source-object ownership and permitted storage route; and
- current release/transform status where applicable.

The implementation must fail closed. No permissive default authorizer should be
wired into a runnable server.

## Configuration

Vwriter is a native Sact service. It reads one configuration file and one
directory of mounted resources, exactly as described in
[`docs/native-service-contract.md`](../../../docs/native-service-contract.md).

```sh
cargo run -p vwriter -- check-config \
  --config ./runners/vwriter/config.json \
  --resources ./runners/vwriter/resources

cargo run -p vwriter -- serve \
  --config ./runners/vwriter/config.json \
  --resources ./runners/vwriter/resources
```

The service half of the configuration is `upload` and `bindings`; the runtime
owns everything else. `WriterPlan` remains the authoritative interpretation of
that half — a request names a binding, and the plan is the only thing that turns
that name into a bucket, a prefix, a table, and a connection id.

The configuration contains only connection IDs. Credentials and endpoints come
from the separately mounted resource files, and `check-config` resolves every
one of them before reporting the revision viable.

## Transport

```text
GET  /health/live    process liveness, never touches a backend
GET  /health/ready   readiness, gating whether Valled sends this replica work
GET  /v1/info        safe service description; names no bucket, prefix, or credential
POST /v1/uploads     begin a multipart upload
POST /v1/uploads/{upload_id}/parts/{part_number}  authorize one direct part upload
POST /v1/uploads/{upload_id}/complete             verify and publish the object
DELETE /v1/uploads/{upload_id}                     abort an unfinished upload
```

The MinIO adapter is wired into the service binary and readiness probes its
configured bucket. The default authenticator remains `DenyAllAuthenticator`, so
a deployment that has not configured a VGate-backed authenticator refuses every
request rather than failing open.

## Next implementation slice

1. Add a VGate-backed internal authenticator for VAPI and Vworker.
2. Add a reaper for expired sessions plus the MinIO lifecycle backstop.
3. Connect VAPI's upload methods to Vwriter.
4. Add the JetStream batch consumer and backend idempotency path.
5. Add one ClickHouse adapter using a single registered SEC transform.

Do not add a generic endpoint that accepts SQL, table names, bucket names, or
database credentials.

# Vwriter

Vwriter is Valle's replicated, policy-gated boundary for object publication and
bounded batch writes. It coordinates writes to MinIO, ClickHouse, and
PostgreSQL without becoming a generic database proxy or requiring bulk bytes to
flow through its HTTP/gRPC request bodies.

This crate is currently a scaffold. It defines the domain, deployment plan,
failure model, security ports, and storage/database adapter ports. Backend and
transport implementations are the next step.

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

Replicas share no authoritative in-memory queue. The WriterRepository
implementation must use PostgreSQL to provide:

- uniqueness by principal, space, and idempotency key;
- canonical request fingerprints to reject key reuse with different inputs;
- atomic claims, normally using `FOR UPDATE SKIP LOCKED`;
- renewable leases with owner and expiry checks;
- retry scheduling;
- durable backend receipts; and
- transactional audit/outbox records.

Claims are filtered by writer and deployment identity. Replicas of the same
deployment compete for work; a writer deployed for another topology role cannot
claim it.

Multipart preparation and abandoned-upload cleanup are also lease claimed.
Listing expired rows without claiming them is insufficient because every
replica would otherwise race to clean up the same session.

The `migrations/0001_init.sql` schema establishes the required control tables.

An instance ID identifies a replica, not a deployment. Valled may deploy
different WriterPlans for different topology roles, while multiple replicas of
the same plan compete for the same due writes.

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

`preparing` is durable before MinIO multipart creation. If a replica dies after
creating a multipart upload but before attaching its backend state, the reaper
uses the deterministic quarantine key/upload identity to find and abort the
orphan.

`finalizing` is lease protected. If the connection fails during multipart
completion, the adapter reconciles the immutable key before attempting another
completion. An ambiguous commit is never blindly retried.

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

The repository reclaims an expired `running` lease. A backend timeout before a
known commit is retryable. A timeout that may have happened after commit enters
`reconciling`; the backend must query its idempotency/commit ledger before any
retry.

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

## Plan validation

The example plan can be checked with:

```sh
cargo run -p vwriter -- check-plan \
  --plan services/rust/vwriter/examples/writer-plan.json
```

The plan contains only connection IDs. Runtime adapters resolve credentials and
endpoints from secrets injected into that particular deployment.

## Next implementation slice

1. Implement the PostgreSQL WriterRepository with atomic claims and lease tests.
2. Implement MinIO ObjectUploadBackend begin/presign/complete/abort/reconcile.
3. Add an authenticated internal transport for VAPI and Vworker.
4. Implement the upload coordinator over the ports.
5. Add a reaper for expired uploads and leases.
6. Connect VAPI's existing BeginUpload and CompleteUpload RPCs.
7. Add one ClickHouse adapter using a single registered SEC transform.

Do not add a generic endpoint that accepts SQL, table names, bucket names, or
database credentials.

# Vwriter TODO

## P0: remove the internal PostgreSQL coordination assumption

Vwriter must not own another coordination database. Its replicated state
belongs in the existing NATS and destination-backend boundaries below.

The intended ownership is:

| Concern | Owner |
| --- | --- |
| Batch work distribution | NATS JetStream work queue |
| In-flight ownership and redelivery | JetStream acknowledgement deadline |
| Long-write heartbeat | JetStream in-progress acknowledgement |
| Multipart upload session state | JetStream KV |
| Atomic upload transitions | JetStream KV revision/CAS |
| Uploaded bytes and incomplete multipart state | MinIO |
| Final write idempotency | Destination backend |
| Required lifecycle/security events | Snoop audit stream |
| Optional detailed progress | Snoop |
| Vux/VAPI status reads | Snoop status projection |

### State interface changes

- [ ] Rename `WriterRepository` to `WriterStateStore`.
- [ ] Remove PostgreSQL-specific language such as `SKIP LOCKED` from the port.
- [ ] Implement upload sessions using a versioned JetStream KV bucket.
- [ ] Use KV compare-and-swap revisions for `preparing`, `uploading`,
  `finalizing`, `reconciling`, `complete`, `aborting`, `aborted`, and `failed`
  transitions.
- [ ] Keep session records longer than the upload expiration so a reaper still
  has the MinIO multipart identity needed for cleanup.

### Replicated batch execution

- [ ] Define one JetStream work-queue stream for Vwriter requests.
- [ ] Derive subjects and durable consumers from the pinned deployment ID and
  writer ID, never the replica/instance ID.
- [ ] Make every replica of the same WriterPlan share the same durable pull
  consumer.
- [ ] Use explicit acknowledgement and bounded `ack_wait`.
- [ ] Send in-progress acknowledgements while a long backend write is healthy.
- [ ] Acknowledge only after the backend commit is confirmed or reconciled and
  the terminal Snoop lifecycle event is durably published.
- [ ] Configure bounded delivery attempts and a dead-letter subject.
- [ ] Apply exponential backoff with jitter to known pre-commit failures.
- [ ] Never blindly retry a `commit_unknown` result.

### Backend idempotency

- [ ] Derive one stable idempotency identity from principal, space, deployment,
  writer binding, source digest, contract, transform/version, and normalized
  configuration digest.
- [ ] MinIO: use immutable/content-addressed keys, conditional creation, and
  existing-object digest reconciliation.
- [ ] ClickHouse: use an applicable deduplication token or an ingestion ledger
  in ClickHouse.
- [ ] PostgreSQL destination: use a unique ingestion key and commit the ledger
  entry and application rows in one transaction.
- [ ] Ensure the target backend, rather than Vwriter process memory, is the
  authority for whether an ambiguous write committed.

### Half-upload cleanup

- [ ] Store the backend multipart ID, quarantine key, owner, expected size, and
  expiration in JetStream KV.
- [ ] Claim expired sessions with a KV CAS transition to `aborting`.
- [ ] Make MinIO multipart abort idempotent.
- [ ] Reconcile `finalizing` sessions against the immutable destination before
  retrying completion.
- [ ] Add a MinIO lifecycle rule that aborts incomplete multipart uploads after
  a longer backstop interval.
- [ ] Test replica death after KV reservation, after multipart creation, during
  finalization, and after MinIO commit but before completion publication.

### Snoop integration

- [ ] Reuse the existing Snoop audit path for required security/lifecycle
  events.
- [ ] Define Vwriter lifecycle events: accepted, uploading, verifying, writing,
  committing, retrying, reconciling, complete, aborted, and failed.
- [ ] Keep lifecycle events mandatory even when user-facing progress is
  disabled.
- [ ] Keep byte, row, and shard progress optional and coalesced.
- [ ] Make Snoop the status interface consumed by VAPI/Vux.
- [ ] Ensure events never contain payload data, raw SQL, credentials, signed
  URLs, or sensitive configuration.
- [ ] Verify Snoop can rebuild its current-status projection from the retained
  event stream after restart.

### Keep from the current scaffold

- [ ] Preserve deployment-pinned `WriterPlan` bindings.
- [ ] Preserve the rule that callers name a binding and contract, never a
  bucket, table, transform, endpoint, or credential.
- [ ] Preserve `ObjectUploadBackend` and reference-based `BatchBackend`
  boundaries.
- [ ] Preserve retryable, terminal, and commit-unknown failure classes.
- [ ] Preserve redaction of presigned URLs.
- [ ] Keep PostgreSQL as an optional application-data destination, not as
  Vwriter's internal state database.

## Later implementation order

1. Refactor the repository port into the JetStream-backed state interface.
2. Implement upload-session KV transitions and cleanup/reconciliation tests.
3. Implement the shared JetStream batch consumer and replica tests.
4. Implement Snoop lifecycle/status projection.
5. Implement the MinIO multipart adapter.
6. Connect VAPI upload methods to Vwriter.
7. Add one ClickHouse transform-backed batch adapter.

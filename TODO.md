# Sact implementation order

## Runtime contract

The shared native-service contract is in place: `crates/sact-runtime` owns
configuration and resource loading, lifecycle, health endpoints, graceful drain,
the standard error model, request ids, concurrency limits, and optional
progress. Both Vwriter and Vreader support `check-config` and `serve` over it.
See `docs/native-service-contract.md`.

What remains on the contract itself:

- [ ] Define a transport-neutral Sact invocation event stream containing
  progress, result, and failure frames.
- [ ] Make Vworker consume Sact event streams and translate permitted progress
  frames into authoritative NATS envelopes.
- [ ] Route those envelopes through Snoop, then expose status through VAPI to
  Vux. Neither Sact services nor Vux should connect directly to NATS.
- [ ] Keep progress optional and droppable; require exactly one terminal result
  or failure from every invocation.
- [ ] Replace `DenyAllAuthenticator` in both services with a VGate-backed
  authenticator. Until then every request is refused, which is the correct
  default but not a usable one.
- [x] Give the MinIO upload and read adapters real bucket probes. ClickHouse and
  PostgreSQL adapters still need their own probes when added.
- [ ] Add a mandatory audit sink. `TracingAuditRecorder` writes to the process
  log so a service is never started without auditing at all, but it is not
  durable.

## ABI and language support

- [ ] Decide whether resident lifecycle requires a new Sact ABI or an additive
  Vact ABI revision. Do this with Vworker; do not publish an unusable WIT first.
- [ ] Add initialization, readiness, flush, and shutdown only when Vworker can
  host those calls.
- [ ] Add a Rust guest SDK or reuse Vact SDK from one canonical WIT source.
- [ ] Add one minimal Python component after the Rust vertical slice works.
- [ ] Add one minimal Go component after the Rust vertical slice works.
- [ ] Run the same ABI conformance fixtures against all supported languages.

## Security invariants

- [ ] Callers select a binding and contract, never an endpoint, credential,
  bucket, table, SQL statement, or transform body.
- [ ] Resolve connection identities only from Valled-sealed resources.
- [ ] Reauthorize every binding against the active VGate release and principal.
- [ ] Keep signed URLs, SQL, credentials, and document contents out of errors,
  audit events, and progress events.
- [ ] Preserve idempotency across replica death and ambiguous backend commits.

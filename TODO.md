# Sact implementation order

Sact work still required

- [x] Define the minimal native-service descriptor in Valle Core and reuse its
  resource-kind contract in Sact.

1. Add explicit demo authentication
Both runnable binaries currently use DenyAllAuthenticator, so every real request fails.
Add a development-only static bearer authenticator:
- Enabled explicitly, never automatically.
- Reads the token from an environment variable such as SACT_DEMO_TOKEN.
- Produces a fixed configured principal and space.
- Rejects missing or incorrect tokens.
- Leaves DenyAllAuthenticator as the default.

This is small and unlocks the existing MinIO HTTP endpoints.


2. Prove the MinIO path live
The implementation exists, but the integration test has not run successfully against live MinIO.
- Run multipart begin.
- Authorize and upload multiple parts.
- Complete the upload.
- Verify the returned digest and immutable object.
- Download it through Vreader.
- Verify identical bytes.
- Abort one incomplete upload.
No new architecture is required here.

3. Wire Vwriter’s existing batch abstractions into the application
BatchWrite, BatchBackend, and BackendRegistry exist, but WriterApplication only wires ObjectUploadBackend.

#### Add:

>POST /v1/batches

That path should:
- authenticate;
- validate the request;
- resolve the pinned binding_id;
- verify the contract and maximum source size;
- authorize SubmitBatch;
- derive a stable write ID;
- resolve the configured backend;
- execute it;
- return a BatchReceipt.

>WriterApplication::check_backends() must also probe configured batch backends, not only the upload backend.
>Sact still should not consume NATS. Vworker will eventually call this endpoint.

4. Implement the one ClickHouse writer adapter

#### Add one ClickHouseBatchBackend supporting exactly the demo transform:

>sec-cik-candidates-v1


#### Required pieces:
- A validated ClickhouseConnection resource type.
- A ClickHouse HTTP client.
- One code-owned transform definition.
- A Vwriter binding such as sec-cik-candidates.
- Source-route validation against the supplied immutable ObjectRef.
- ClickHouse reading the NDJSON/CSV object directly from MinIO.
- A basic deduplication identity based on source digest and CIK.
- A result containing the affected-row count.
The binding needs access to both:
- the ClickHouse connection;
- the trusted MinIO source connection/route.
That relationship is currently missing from BackendTarget::Clickhouse, which only names the ClickHouse connection, database, table, and transform. Add a pinned source connection/route rather than allowing the request to provide it.

5. Implement one bounded ClickHouse reader query

Only necessary if the recording will display actual candidates in Vux—which I think it should.

#### Add one query ID:

>list-sec-cik-candidates-v1

It should:
- accept only bounded scalar filters;
- impose a configured maximum row count;
- never accept SQL from the caller;
- return the first candidate page.

For the demo, I would allow a small bounded inline page rather than materializing every query result into another MinIO file. Something like 100 rows and a strict response-size limit is sufficient. Large exports can use the reference-oriented path later.

6. Add runnable demo configuration

Update the existing runner directories:
- Vwriter: MinIO upload plus sec-cik-candidates ClickHouse binding.
- Vreader: MinIO document binding plus candidate-list query binding.
- Add clickhouse-primary.example.json templates.
- Keep real resource files ignored.
- Add one shared multi-stage Dockerfile with separate Vwriter and Vreader targets if they must run in k3s. If they run with cargo run for the recording, the Dockerfile can wait.

One final Sact integration test

The Sact definition of done should be one test proving:
upload bytes
    → immutable MinIO ObjectRef
    → submit BatchWrite
    → ClickHouse candidate rows
    → Vreader candidate query

That test does not need NATS, Valled, VAPI, Vux, OCI signing, rollback, Snoop, or replica-failure testing.

Not required inside Sact for the recording

Defer these:
- NATS or JetStream consumers.
- Snoop progress sinks.
- VGate-issued production assertions.
- OCI service publishing.
- Automatic configuration mounting.
- Kubernetes Service creation.
- Abandoned-session reaper.
- PostgreSQL adapters.
- Python and Go implementations.
- General-purpose transform registries.
- Removing the unused WriterStateStore scaffold.
- Production-grade ambiguous-commit reconciliation.

## Vtrace

Vtrace extracts Solana transactions into `gumpla.facts` on demand. The
extraction shape is in place — `DataSource` boundary, Carbon decoding, fact
mapping, ClickHouse sink, bounded investigator-driven traces — and is verified
against live mainnet by `tests/rpc_live.rs`.

What remains:

- [ ] Add the `SolanaRpc` variant to `ServiceResourceKind` in Valle Core. Until
  then Valled cannot seal or mount the RPC credential, so Vtrace is runnable
  locally but not deployable. `ResourceKind::deployable()` returns `None` for
  it, which is what keeps this from being a surprise at deploy time.
- [ ] Prove `DirectClickhouseSink` against live ClickHouse. The adapter and its
  row encoding are tested, but no `INSERT` has run against a real
  `gumpla.facts`.
- [ ] Replace `DirectClickhouseSink` with a Vwriter-routed `FactSink` once
  Vwriter's `/v1/batches` and its ClickHouse `BatchBackend` land (items 3 and 4
  above). Vtrace bypasses Vwriter today, deliberately and visibly; the port is
  already the right seam, so only the adapter changes.
- [ ] Wire vdupe. Overlapping traces re-emit identical rows today, by design;
  `fact_id` is deterministic so a `ReplacingMergeTree` or a vdupe pass
  collapses them without Vtrace changing.
- [ ] Add the Yellowstone gRPC datasource when near-real-time monitoring is
  needed. It implements `DataSource` and adds a `SourceSelector` variant;
  nothing downstream of the trait changes. A streaming source simply never
  emits `SourceEvent::Exhausted`.
- [ ] Decide what a generic `/v1/invoke` means for a trace. The invocation
  contract carries object references; a trace's subject is an address. Vtrace
  answers `not_implemented` there rather than inventing a mapping, and this
  should be settled with the Vworker work that will consume it.
- [ ] Serve more than one binding. `serve` currently refuses a plan with
  several, because a registry keyed by selector would be scaffolding until
  there is a second source kind to key on.
- [ ] Decode beyond SPL Token transfers — Token-2022, and mints and burns as
  their own predicates rather than folded into `transferred_to`.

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

## Vextract

The [extraction service](services/rust/vextract/README.md) now runs Xberg with
configurable rules, validated evidence and MinIO-backed manifests.

- [x] Implement bounded Xberg CSV/TSV, text, Markdown and HTML readers.
- [x] Implement column and named-text-capture recipes with real-file tests.
- [x] Implement scoped MinIO storage, conditional commits and replay reconciliation.
- [x] Wire `serve`; test native HTTP extraction against an S3 protocol fixture.
- [x] Add local `extract` command and runnable synthetic CSV/HTML examples.
- [ ] Run live MinIO verification and prove a real Vworker invocation end to end.
- [ ] Add streaming batches and multipart manifests before large seed imports.
- [ ] Add per-record rejection details and exact text-capture highlighting.
- [ ] Enable more document formats against representative evidence files.
- [ ] Add model/profile and extension executors behind the recipe contract.
- [ ] Connect Vux recipe preview, evidence highlighting and regression examples.
- [ ] Separate an independently publishable core after proving the adapter API.

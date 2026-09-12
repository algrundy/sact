# Sact implementation order

## Demo path

- [ ] Extend the Vworker host boundary with typed writer operations rather than
  exposing storage or database credentials to a guest.
- [ ] Finish Vwriter's MinIO multipart begin, part authorization, completion,
  reconciliation, and abort adapters.
- [ ] Connect VAPI's upload endpoints to the deployed Vwriter service.
- [ ] Return immutable `ObjectRef` values and detected physical format after
  upload finalization.
- [ ] Implement Vreader's MinIO range/download adapter.
- [ ] Implement one ClickHouse reader query and one ClickHouse writer transform
  selected exclusively through deployment-pinned binding IDs.
- [ ] Publish both services through the same signed, content-addressed release
  flow used by Vact.
- [ ] Deploy the services through Valang/Valled and run the complete document to
  fact-candidate slice.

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

# Sact functionality and code map

Sact owns resident service behavior. Valled deploys the process and Vworker
delivers jobs; Sact does not add another scheduler. Inspected 2026-10-25.
See [deployment procedure](deploy.md) and [wire contract](native-service-contract.md)
for operational details.

## Read a native service in this order

1. `main` assembles trusted configuration, resources, storage and application.
2. `http` handles protocol/identity and delegates to application methods.
3. `app` validates the binding, authority and operation, then calls ports.
4. `ports` defines external work; adapters perform storage, database, HTTP or
   device operations. Exact file names vary by service.
5. Tests inject ports or fixtures and check failure behavior as well as output.

## Shared runtime

| Capability | Source | Boundary to preserve |
| --- | --- | --- |
| Startup configuration and resource resolution | [service](../crates/sact-runtime/src/service.rs): `bootstrap`, `load`; [configuration](../crates/sact-runtime/src/config.rs) | Configuration selects resource IDs; resource files hold endpoints and credentials |
| Mounted-token authentication | [auth](../crates/sact-runtime/src/auth.rs): `MountedToken` | The application still checks principal, space, binding and operation permissions |
| Resource parsing | [resources](../crates/sact-runtime/src/resource.rs): `ResourceKind`, `ResourceSet` | A parsed connection kind is not proof that Core/Valled can deploy it |
| Readiness, concurrency, request limits and drain | [server](../crates/sact-runtime/src/server.rs): `build_router`, `serve`; [lifecycle](../crates/sact-runtime/src/lifecycle.rs), [health](../crates/sact-runtime/src/health.rs) | Liveness and readiness mean different things; drain refuses new work |
| Errors and progress | [error](../crates/sact-runtime/src/error.rs): `ServiceError`; [progress](../crates/sact-runtime/src/progress.rs) | Stable error codes; optional progress cannot determine work success |

Runtime tests live alongside their implementations. Native job envelopes are
re-exported by [the runtime library](../crates/sact-runtime/src/lib.rs) from
Valle Core; avoid creating competing request/result types.

## Services

| Functionality | Implementation | Tests and current limits |
| --- | --- | --- |
| Vwriter: policy-gated durable writes and uploads | [application](../services/rust/vwriter/src/app.rs), [plans](../services/rust/vwriter/src/plan.rs), [backend ports](../services/rust/vwriter/src/ports.rs), [MinIO](../services/rust/vwriter/src/minio.rs) | [Service contract](../services/rust/vwriter/tests/service_contract.rs), [MinIO integration](../services/rust/vwriter/tests/minio_integration.rs); inspect current backends before assuming a general fact-write endpoint |
| Vreader: bounded authorized object/database reads | [application](../services/rust/vreader/src/app.rs), [planning](../services/rust/vreader/src/plan.rs), [SQL backends](../services/rust/vreader/src/sql.rs), [MinIO](../services/rust/vreader/src/minio.rs) | [Service contract](../services/rust/vreader/tests/service_contract.rs), [SQL tests](../services/rust/vreader/tests/sql_backends.rs); queries are registered contracts, not model-authored SQL |
| Vextract: recipes, structured extraction and PDF text | [application](../services/rust/vextract/src/app.rs), [pipeline](../services/rust/vextract/src/pipeline.rs): `extract_manifest`; [recipes](../services/rust/vextract/src/recipe.rs), [PDF](../services/rust/vextract/src/pdf.rs) | [Contract tests](../services/rust/vextract/tests/contracts.rs), [PDF tests](../services/rust/vextract/tests/pdf_text.rs); [README](../services/rust/vextract/README.md) describes text-layer PDF support and OCR limits |
| Vner: ONNX mention candidates | [application](../services/rust/vner/src/app.rs), [engine](../services/rust/vner/src/engine.rs), [pinned assets](../services/rust/vner/src/assets.rs) | [Invocation tests](../services/rust/vner/tests/invoke.rs), [engine tests](../services/rust/vner/tests/engine.rs); candidates are not verified identities |
| Vprose: source-backed text observations | [HTTP service](../services/python/vprose/service.py), [engine](../services/python/vprose/engine.py), [spaCy adapter](../services/python/vprose/spacy_engine.py), [patterns](../services/python/vprose/patterns.py) | [Service tests](../services/python/vprose/tests/test_service.py), [engine tests](../services/python/vprose/tests/test_engine.py); co-mentions do not establish relationships |
| Vtrace: Solana history into decoded transfer facts | [application](../services/rust/vtrace/src/app.rs), [source boundary](../services/rust/vtrace/src/source.rs), [RPC](../services/rust/vtrace/src/rpc.rs), [decode](../services/rust/vtrace/src/decode.rs), [facts](../services/rust/vtrace/src/facts.rs) | [Pipeline tests](../services/rust/vtrace/tests/extraction_pipeline.rs), [live RPC tests](../services/rust/vtrace/tests/rpc_live.rs); [direct sink](../services/rust/vtrace/src/direct_clickhouse.rs) is an explicit adapter, not evidence of a Vwriter integration |
| Vrf: bounded RF capture and durable retry handling | [application](../services/rust/vrf/src/app.rs), [manifest](../services/rust/vrf/src/manifest.rs), [configuration](../services/rust/vrf/src/config.rs) | [Capture fixture](../services/rust/vrf/tests/fixture_capture_test.rs), [idempotency](../services/rust/vrf/tests/idempotency_storage_test.rs), [device lifecycle](../services/rust/vrf/tests/device_lifecycle_test.rs); fixture capture is not a physical measurement |
| Vtransform: resident fact blueprints and versioned definition resolution | [application](../services/rust/vtransform/src/app.rs), [registry](../services/rust/vtransform/src/registry.rs), [fact mapping](../services/rust/vtransform/src/fact_engine.rs), [ledger](../services/rust/vtransform/src/fact_store.rs) | [Guide](../services/rust/vtransform/README.md), [fact/replay tests](../services/rust/vtransform/tests/facts.rs), [registry tests](../services/rust/vtransform/tests/registry.rs); declarative mode executes, SQL mode remains a scaffold |
| Vhttp: bounded HTTP acquisition | [entry point](../services/deno/http-target/main.ts), [shared server](../services/deno/shared/server.ts), [configuration](../services/deno/shared/config.ts), [store](../services/deno/shared/store.ts) | [Target tests](../services/deno/tests/targets.test.mjs), [integration](../services/deno/tests/service.integration.mjs); takes a pinned `target-job-v1`, not an unrestricted URL |
| Vbrowser: bounded browser capture | [Playwright entry point](../services/deno/playwright-target/main.ts), shared Deno modules above | [Browser smoke test](../services/deno/tests/browser.smoke.ts); [Deno guide](../services/deno/README.md) records missing deployment resource/scratch integration |

## Where to add acquisition work

The existing HTTP/browser services capture bounded target responses. They do
not implement a general agent-controlled browser session or an arbitrary Deno
script tool. An agent selecting these capabilities also needs authorized job
submission, result retrieval and a tested recovery loop. Keep those additions
explicit rather than treating service code as a complete acquisition agent.

## Verification entry points

```sh
cargo test --locked --offline -p sact-runtime
cargo test --locked --offline -p vreader --test service_contract
cargo test --locked --offline -p vwriter --test service_contract
node --experimental-strip-types services/deno/tests/targets.test.mjs
```

These are suggested checks, not a new verification report. SQL, object-store,
model, browser and physical-device tests can need additional resources; read
their setup before running them. See the owning service README for prerequisites.

# Vtransform

A resident Sact **scaffold** for versioned JSON transform definitions. Vworker owns
JetStream delivery and invokes this service through the existing native-service
protocol. A work envelope carries a binding ID, one immutable source object
reference, and the exact transform revision Valled pinned (`{id, revision,
digest}`); it never carries SQL or credentials. Connection credentials are
mounted as separate Sact resources.

Definitions live in Valled's PostgreSQL transform catalog, not in the image or a
mounted directory. An operator registers immutable revisions and moves a
per-transform active pointer with `valled transform register|activate|show`;
jobs can only *select* a transform ID. The deployment pins each binding's
catalog namespace (`transform_namespace`) and contracts — never a digest. When
Valled schedules a job it resolves the active revision inside that namespace and
pins its exact BLAKE3 digest into the job, atomically with the outbox message, so
later activation never changes a queued job or its retries.

The service opens the catalog read-only (`catalog.postgres_connection_id`, a
`postgres` resource) and polls each namespace's generation. When one moves, it
loads and verifies a complete snapshot of active revisions — every row's bytes
are re-hashed and re-parsed and must match the row's identity and contracts —
and swaps it in with `ArcSwap`. An invalid snapshot is discarded and the
previous one keeps serving. An invocation resolves its job's exact digest: from
the snapshot when present, otherwise by fetching and verifying that revision
directly (for example, activated after this replica's last poll, or no longer
active but owed to a queued job). It holds its own `Arc` for the whole
invocation. Revisions are never overwritten or deleted.

## Try the scaffold

```sh
cargo run -p vtransform -- check-definition runners/vtransform/definitions/example.json
cargo run -p vtransform -- check-config --config runners/vtransform/config.json --resources runners/vtransform/resources
```

`check-config` needs local `clickhouse-primary.json` and `transform-catalog.json`
resources copied from the example templates; it does not connect. Real resources
are gitignored. `serve` also requires the standard mounted bearer token
(`SACT_AUTH_TOKEN_FILE`) and stays unready until it has loaded one valid catalog
snapshot. `/health/live`, `/health/ready`, and `/v1/info` are available. The
authenticated `/v1/invoke` validates the deployment, space, binding, source
scope and pinned transform, then returns **501 `not_implemented`**. It does not execute SQL, write rows,
claim idempotency or emit an output. This is intentional: ClickHouse execution,
immutable-source verification, durable receipt/replay reconciliation and the
output reference must be implemented as one coherent next step.

The JSON `sql` field is operator-authored executable code. Parsing and digesting
it does not make it safe to run. The future adapter must use a restricted
ClickHouse identity, a fixed MinIO route, explicit source schema, output-contract
validation, and a durable idempotency ledger. It must not accept arbitrary SQL
or URLs from a job. The definition is not a ClickHouse stored procedure.

Current sample definitions are synthetic, not assertions about the CH Robinson
case. Add a mapping only after acquiring and inspecting a real structured
source; filings and unstructured documents remain on the document-extraction
path.

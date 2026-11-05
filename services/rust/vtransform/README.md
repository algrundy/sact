# Vtransform

Resident Sact execution of versioned declarative **fact blueprints**, alongside
the earlier SQL-transform scaffold. Vworker owns JetStream delivery; Valled owns
registration, activation and per-job exact revision/digest selection.

Schema-2 definitions select JSON rows, filter string fields, map assertions and
join exact evidence records. Input and output bytes are bounded and verified.
The fact runtime atomically commits append-only PostgreSQL assertions and an
idempotency receipt, and returns a verified immutable `fact-assertions-v1` object.
Assertions are `unreviewed`; source mentions do not establish real-world claims.

See the [fact service/deployment guide](../../../../valle/docs/fact-service.md)
for the definition lifecycle, deployment commands, fresh complaint proof, query
contract, limits and integration boundaries. The example definition and service
configuration live under `runners/vtransform/facts/`.

```sh
cargo run --locked -p vtransform -- check-definition runners/vtransform/facts/document-mentions-usdot.json
cargo test --locked -p vtransform
cargo clippy --locked -p vtransform --all-targets --no-deps -- -D warnings
```

`serve` loads the mounted bearer token and resource identities, polls the
read-only catalog, checks its fact ledger/object-store dependencies and serves
`/health/live`, `/health/ready`, `/v1/info`, `/v1/invoke` and `/v1/facts/query`.
`migrate-facts` is an explicit operator command; normal service startup does not
perform DDL. Runtime database credentials and destinations are fixed by its
binding. Requests carry no SQL, credentials or namespace authority.

The registry keeps immutable, digest-verified snapshots and resolves old pinned
revisions after activation moves. Invalid reloads retain the previous snapshot.

Schema-1 SQL definitions remain accepted by the shared catalog, and the old
ClickHouse binding configuration remains compatible. Their execution still
returns 501 `not_implemented`. Declarative fact bindings cannot execute SQL.
The generic ClickHouse transform path, Vwriter database batch adapters, automatic
DB-change subscriptions, review/retraction actions and Vux/Wallace integration
are separate work.

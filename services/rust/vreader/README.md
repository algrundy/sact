# Vreader

Vreader is Valle's replicated, policy-gated boundary for object and registered
database reads. Requests name a deployment-pinned binding and contract; they do
not provide endpoints, credentials, arbitrary SQL, buckets, or tables.

Large results remain in MinIO. A database adapter materializes a bounded page
as an immutable object and returns its `ObjectRef`. Direct downloads use scoped,
short-lived URLs after authorization.

This crate currently defines the reader plan, bounded request/result model,
authorization and audit ports, progress boundary, backend interface, and plan
validator. MinIO, ClickHouse, PostgreSQL, NATS, and Snoop adapters remain to be
implemented.

From the Sact workspace root:

```sh
cargo run -p vreader -- check-plan \
  --plan services/rust/vreader/examples/reader-plan.json
```

# Vreader

Vreader reads through deployment-pinned bindings. It supports MinIO objects and
one code-owned SQL query, `facts-for-address-v1`, through either ClickHouse or
PostgreSQL. The SQL paths share parameter validation, pagination and immutable
page storage; only their database connections and query syntax differ.

A SQL binding pins its database or schema, query ID, and MinIO `page_store`.
The caller supplies one text parameter, `address`, to `POST /v1/reads`:

```json
{"binding_id":"facts-clickhouse","contract":"facts","input":{"kind":"query","parameters":{"address":"walletA"}},"maximum_rows":50,"cursor":null}
```

The query finds rows where the address is `subject_id` or `object_id`, keeps the
newest row per `fact_id`, and orders by `observed_at` and `fact_id`. Each result
page contains at most 100 rows and 1 MiB. The receipt returns a MinIO `ObjectRef`,
row count and an offset cursor. Pass the returned cursor to the next read.
`POST /v1/downloads` on the same binding signs a GET for its result page. A
cursor beyond 100,000 is refused; use a narrower query or a bulk export for
larger scans. The database must already contain `<database-or-schema>.facts`
with `fact_id`, `subject_id`, `object_id`, and `observed_at` columns.

The example bindings live in
[`runners/vreader/examples/sql-config.json`](../../../runners/vreader/examples/sql-config.json).
Their resource templates are in `runners/vreader/examples/resources`; MinIO uses
the existing `runners/vreader/resources/minio-primary.example.json`. Copy and
edit these into a separate mounted resource directory before running
`check-config` or `serve`. The default runner config still serves its MinIO
document binding.

```sh
cargo test -p vreader
cargo clippy -p vreader --all-targets --no-deps -- -D warnings
```

The ClickHouse test checks the HTTP query, parameter separation, pagination and
page object. The PostgreSQL test runs against a disposable database:

```sh
VREADER_TEST_POSTGRES_URL='postgresql://reader:password@127.0.0.1:5432/testdb?sslmode=disable' \
  cargo test -p vreader --test sql_backends postgres_reads_actual_rows_and_paginates -- --ignored
```

That test creates and removes only its unique test schema. SQL text cannot come
from a request. Connection URLs and credentials live in mounted resources and
are redacted from errors. The existing mounted-token and binding authorization
still apply. Database table creation, Vux wiring and broader query catalogs are
separate work.

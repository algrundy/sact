# The native Sact service contract

Every Sact service presents the same runtime surface to Valled, whatever it
does and whatever language it is written in. This document is that surface. The
Rust implementation lives in `crates/sact-runtime`; a Go or Python service must
match this document rather than that crate.

Two contracts exist in this repository and they are not the same thing. This
one governs a **native service**: a long-lived process that Valled deploys,
health-checks, and drains. `wit/` governs the **WebAssembly component** ABI used
by Vworker for guest code. A service may eventually be both; it must not confuse
the two.

## 1. Runtime directory

A service is started with two paths, and nothing else it needs comes from
anywhere but those paths plus its command line.

```text
/run/valle/config/service.json     one configuration file
/run/valle/resources/              one directory of resource files
```

In production Valled generates the configuration and mounts the decrypted
resources on an in-memory volume. Locally the same files live under `runners/`:

```text
runners/
  vwriter/
    config.json
    resources/
      minio-primary.example.json   committed template
      minio-primary.json           real, gitignored
  vreader/
    ...
```

The layout is identical in both places; only the prefix differs. That is what
keeps one production convention from making local development painful.

## 2. Configuration

`config.json` carries permissions, limits, and resource *identifiers*. It must
never carry a credential, an endpoint, or a path to either.

```json
{
  "schema_version": 1,
  "deployment_id": "00000000-0000-0000-0000-000000000001",
  "service_id": "vwriter",
  "runtime": {
    "listen_address": "0.0.0.0:8080",
    "maximum_in_flight": 64,
    "shutdown_grace_seconds": 30,
    "request_timeout_seconds": 60
  },
  "progress": {
    "maximum_detail": "lifecycle"
  }
}
```

`schema_version`, `deployment_id`, `service_id`, `runtime`, and `progress` are
owned by the runtime and mean the same thing in every service. Every other
top-level key belongs to the service.

Optional `runtime` keys and their defaults:

| Key | Default | Meaning |
| --- | ---: | --- |
| `maximum_in_flight` | 64 | Concurrently executing requests |
| `shutdown_grace_seconds` | 30 | Drain window before cancellation |
| `request_timeout_seconds` | 60 | Per-request deadline, queueing included |
| `readiness_interval_seconds` | 10 | Backend re-probe interval |
| `readiness_failure_threshold` | 3 | Consecutive failures before unready |

Loading rules, all of them mandatory:

- Reject unknown fields anywhere in the document. An unrecognized key is far
  more likely to be a typo that silently disables a limit than a
  forward-compatible addition.
- Reject unsupported `schema_version` values.
- Validate every limit **before** opening the listener.
- Resolve every `connection_id` at startup, not on first use.
- Reject duplicate resource ids.
- Reject resource files that are not regular files.
- Optionally reject mounted resources the configuration does not use. The Rust
  services do this by default and take `--allow-unused-resources` to opt out.
- Never log the parsed resource structure.
- Never hot-reload. A changed configuration is a new deployment revision, which
  is what makes rollback deterministic.

## 3. Resources

One file per connection, named for the id it declares.

```json
{
  "schema_version": 1,
  "resource_id": "minio-primary",
  "kind": "minio",
  "endpoint": "http://minio:9000",
  "region": "us-east-1",
  "access_key_id": "minioadmin",
  "secret_access_key": "minioadmin",
  "allow_http": true
}
```

`kind` is one of `minio`, `postgres`, `clickhouse`, `nats`. A file must declare
the `resource_id` its filename claims, so a mount that lands in the wrong place
cannot silently answer for a connection it was never meant to serve.

Files ending in `.example.json`, and files beginning with `.`, are skipped. The
first is how templates are committed; the second is how Kubernetes projects a
secret volume.

### The authority boundary

```text
request selects a binding
    ↓
configuration selects connection_id, bucket, and prefix
    ↓
resource file resolves connection_id to credentials
```

Nothing flows the other way. A request must never be able to supply an
endpoint, a credential, a bucket, a prefix, or a resource-file path. If it
could, a caller could widen its own authority by crafting a request.

## 4. Lifecycle

```text
starting
   │ configuration validated
   │ resources loaded
   │ backend connection verified
   ▼
ready
   │ SIGTERM or Ctrl-C
   ▼
draining
   │ stop accepting new work
   │ wait for active requests
   ▼
stopped
```

A failed startup goes `starting → failed` and the process exits nonzero.

The listener opens while the service is still `starting`, so readiness can
answer `503` rather than refusing the connection, and so the backend probe runs
against a live process.

## 5. Health

`GET /health/live`

- `200` while the process and its event loop are running.
- Never consults a backend. A storage outage must not get every replica killed
  and restarted into the same outage.

`GET /health/ready`

- `503` during startup.
- `200` once configuration, resources, and the first backend probe succeed.
- `503` while draining.
- `503` when a required backend has been unreachable for
  `readiness_failure_threshold` consecutive probes.

A replica that loses a backend stays in the `ready` state and reports unready,
so it rejoins rotation without a restart when the backend returns.

Valled uses readiness to decide whether a new revision may become active.

## 6. Shutdown

On `SIGTERM` or Ctrl-C:

1. `ready` → `draining`.
2. `/health/ready` returns `503`.
3. Stop accepting new work; reject requests queued for capacity.
4. Let requests already running finish.
5. Wait at most `shutdown_grace_seconds`.
6. Cancel anything still running after that deadline.
7. Flush audit and progress queues against a short bounded deadline.
8. Close backend clients and exit successfully.

**Do not abort in-flight backend sessions.** A MinIO multipart upload must
survive the replacement of the replica that started it. Abandoned sessions are
expired later by reconciliation, not torn down here.

Admission control is a semaphore of `maximum_in_flight` permits held for the
whole of a request. A request waiting for a permit when a drain begins is
rejected cleanly with `service_unavailable`.

## 7. Errors

One shape, every service, every failure:

```json
{
  "request_id": "01a09b57-565b-76a0-aaae-bb3c027396ca",
  "code": "backend_unavailable",
  "message": "the configured storage backend is temporarily unavailable",
  "retryable": true
}
```

The same id is returned in the `x-request-id` response header. An inbound
`x-request-id` is ignored: a caller-chosen id would let a caller collide two
unrelated operations in the audit trail.

| Condition | HTTP | Code | Retryable |
| --- | ---: | --- | --- |
| Missing/invalid authentication | 401 | `unauthenticated` | No |
| Binding not authorized | 403 | `forbidden` | No |
| Invalid request | 400 | `invalid_request` | No |
| Operation not found | 404 | `not_found` | No |
| Idempotency conflict | 409 | `idempotency_conflict` | No |
| Draining or at capacity | 503 | `service_unavailable` | Yes |
| Backend temporarily unavailable | 503 | `backend_unavailable` | Yes |
| Operation timed out | 504 | `operation_timeout` | Yes |
| Ambiguous backend commit | 503 | `commit_unknown` | Reconcile |
| Unexpected internal fault | 500 | `internal_error` | No |
| Operation not wired in this build | 501 | `not_implemented` | No |

A public message must never contain credentials, presigned URLs, raw
authorization headers, internal endpoints, filesystem paths, SQL, or bucket and
object names the caller was not already authorized to know. Log the private
underlying error against the same `request_id` and return only the safe half.

Two different audiences ask "should this be retried", and they can disagree.
A service's internal work loop asks whether *this replica* should try again; a
caller asks whether *resubmitting* is worthwhile. A lost lease is the usual case
where the answers differ.

## 8. Progress

Progress is optional and informational. It never decides whether an operation
succeeded, it never blocks the work that produced it, and it is always safe to
drop. Audit is the opposite: authorization decisions and final outcomes are
mandatory and travel a different path.

A caller requests `disabled`, `lifecycle`, or `detailed`. The deployment sets a
ceiling in `progress.maximum_detail`. The effective detail is the lesser of the
two, so a caller cannot talk a deployment into emitting more than its operator
allowed. Everything defaults to `disabled`.

A `lifecycle` ceiling strips the counters from a detailed event rather than
dropping the event.

```json
{
  "schema_version": 1,
  "event_id": "019...",
  "operation_id": "019...",
  "request_id": "019...",
  "deployment_id": "00000000-0000-0000-0000-000000000001",
  "service_id": "vwriter",
  "stage": "uploading",
  "completed_units": 50331648,
  "total_units": 104857600,
  "unit": "bytes",
  "occurred_at": "2026-09-13T12:00:00Z"
}
```

Delivery must be bounded, rate-limited, best effort, safe to drop, and free of
filenames, document contents, URLs, and credentials. The Rust runtime enforces
this structurally: emission is a non-blocking send onto a bounded queue drained
by a background task, so a wedged sink costs events rather than latency.

`NoopProgressSink` is the default. A NATS sink for Snoop and Vux comes later.

## 9. Transport separation

```text
HTTP handler
    ↓
authenticated request context
    ↓
application method
    ↓
authorization
    ↓
binding lookup
    ↓
backend registry
    ↓
backend adapter
```

An HTTP handler must not call a backend SDK. Handlers collect credentials,
deserialize a request, and call an application method; that is all. This is what
makes a second transport — NATS, for Vworker — a matter of adding a caller
rather than rewriting the work.

The authenticated context is constructed only by an authenticator, never
deserialized from request JSON. A caller that could name its own principal or
space would be authorizing itself.

## 10. Command line

Two subcommands, identical in every service:

```sh
<service> check-config --config <path> --resources <dir>
<service> serve        --config <path> --resources <dir>
```

Both default to the container paths, so a container needs no arguments.

`check-config` loads and validates everything, resolves every `connection_id`,
prints a machine-readable report, and exits. The report restates the
configuration and names the resources that resolved; it never contains a
resource body, so it is safe to paste into a ticket. A nonzero exit means the
revision is not viable.

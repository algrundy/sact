# Node target services

Two native services share the same Valle service protocol:

- `vhttp` fetches bounded GET/POST HTTP API responses.
- `vbrowser` loads a page with Playwright/Chromium and captures its final HTML.

Both expose `GET /health/live`, `GET /health/ready`, `GET /v1/info`, and
`POST /v1/invoke`. The invocation is Vworker's native-service envelope, not an
arbitrary URL or script. It names one pinned binding and one immutable
`target-job-v1` input object. The service reads the job from MinIO, applies the
binding's origin/path/method/size limits, and writes one immutable
`target-capture-v1` output object. Its result contains an object reference,
never the fetched body. Vworker then publishes that reference.

The job document is JSON (see `examples/`):

```json
{
  "schema_version": 1,
  "path": "/api/transactions",
  "method": "GET",
  "query": { "address": "example" }
}
```

For a JSON POST, use `"method":"POST","body_json":{...}`. Browser jobs use GET
and may set `wait_for_selector`. The capture object is JSON containing `status`,
`final_url`, `content_type`, `observed_at`, `body_sha256`, and `body_base64`. It
is bounded by `maximum_output_bytes`.

## Retries

Each invocation commits a create-only receipt at
`<output_prefix>/commits/<key>.json`. The key covers the deployment, space,
binding and idempotency key, and the receipt fingerprint covers the input
reference, binding and execution scope. A retry with the same key and work
returns the recorded capture without fetching the target again. The same key
with different work fails with `409 idempotency_conflict`. If two attempts
race, the first committed capture is the result.

## Configuration and resources

`runners/vhttp` and `runners/vbrowser` follow the same layout as the Rust
services. Configurations contain binding policy and resource IDs. Resource files
contain the target origin/credentials (`http_target`) and MinIO
endpoint/credentials. For local use, copy each `*.example.json` to the same name
without `.example`, then edit the copies. Real resource files are gitignored.
Set `SACT_AUTH_TOKEN_FILE` to a file containing a random printable token of at
least 16 characters. The service does not start without it.

```sh
node services/node/http-target/main.ts check-config \
  --config runners/vhttp/config.json --resources runners/vhttp/resources
```

`serve` is the default action. Readiness requires a successful HEAD request to
the configured output bucket. A MinIO bucket must exist before starting. Every
invocation requires the mounted bearer token and the three
`x-valle-principal-id`, `x-valle-space-id`, and `x-valle-deployment-id` headers.
Only Vworker should possess that token.

An `http_target` may set `proxy_url`. Vhttp then sends every target request
through it with undici's `ProxyAgent`: plain-HTTP targets in absolute form,
HTTPS targets through CONNECT. Vbrowser passes it to Chromium's proxy setting.

For Valle's Vproxy runner listener, also set `proxy_token` (16–1024
printable characters) and, when the listener's certificate is not publicly
trusted, `proxy_ca_pem`. Vhttp sends the token as `Proxy-Authorization:
Bearer`; Vbrowser gives Chromium `runner`/token for the Basic challenge.
When a job also carries `observation_key`, Vhttp submits the exact response
bytes and provenance to Vproxy's `POST /v1/captures` (`http-target/archive.ts`)
and fails the invocation if the handoff fails. Vproxy stages them and Vnet
archives them as a WARC record. Vbrowser does not submit captures yet, and
Chromium's trust for a private proxy CA is untested.

Vbrowser's request guard does not see redirect hops. A redirect from an allowed
page to another path or origin is requested by Chromium, and only the final-URL
check then refuses the capture. Vhttp checks every hop before following it.

## Layout and dependencies

`shared/` is the runtime: arguments, configuration loading, the object store
client and receipts, and the HTTP server with authentication, readiness probing
and SIGTERM/SIGINT draining. `http-target/` and `playwright-target/` are npm
workspaces so each image installs only its own dependency (`undici` or
`playwright`) from the one committed lock. Sources are TypeScript run directly by
Node's type stripping (Node 22.18 or later), so nothing is compiled.

## PDF acquisition bindings

A Vhttp binding with a `document_pdf` section also publishes the response body
as a document:

```json
"document_pdf": {
  "output_contract": "document.pdf",
  "output_prefix": "sources",
  "maximum_document_bytes": 3145728
}
```

`http-target/document.ts` first verifies the encoded capture: a 200 response, a
PDF (or generic binary) content type, bounded base64 decoding, a body matching
`body_sha256`, and a `%PDF-x.y` header with an `%%EOF` trailer. Any failure
rejects the invocation with a non-retryable 422 before anything is written.
Otherwise the result has two outputs: the unchanged `target-capture-v1` record
(URL, status, content type, time, SHA-256) and the exact original bytes at
`<output_prefix>/blake3/<hex>.pdf` as `application/pdf`, with a BLAKE3 digest
as Vextract expects. The PDF is written create-only, and the receipt records
both outputs, so a retry returns the complete set. The declared contracts are
`accepts: [target-job-v1]` and `emits: [target-capture-v1, document.pdf]`; the
configuration schema is `schemas/vhttp-0.1.0.config.schema.json`.

## Images

From the Sact root:

```sh
podman build -f services/node/http-target/Dockerfile -t valle/vhttp:dev .
podman build -f services/node/playwright-target/Dockerfile -t valle/vbrowser:dev .
```

The HTTP image runs on `node:22.23.4-bookworm-slim` as the `node` user. The
browser image uses `mcr.microsoft.com/playwright:v1.60.0-noble`, matching the
locked `playwright@1.60.0`, and runs as `pwuser`. Neither installs packages at
runtime. Valled selects the digest-pinned image from the service descriptor.

The Playwright pod needs a writable scratch mount with enough space for
Chromium; the current pod template has a read-only root filesystem.

## Local checks

```sh
cd services/node
npm ci
npm run check   # tsc type-check
npm test        # unit, service, receipt, drain and document tests
```

`tests/browser.test.mjs` runs a real Chromium fixture. It is skipped when no
Playwright Chromium is installed; set `PLAYWRIGHT_BROWSERS_PATH`, or run it
inside the browser image:

```sh
podman run --rm --entrypoint node \
  -v "$PWD/services/node/tests:/app/services/node/tests:ro,Z" \
  -w /app/services/node valle/vbrowser:dev --test tests/browser.test.mjs
```

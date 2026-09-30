# Deno target services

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

The job document is JSON:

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

## Configuration and resources

`runners/vhttp` and `runners/vbrowser` follow the same layout as the Rust
services. Configurations contain binding policy and resource IDs. Resource files
contain the target origin/credentials and MinIO endpoint/credentials. For local
use, copy each `*.example.json` to the same name without `.example`, then edit
the copies. Real resource files are gitignored. Set `SACT_AUTH_TOKEN_FILE` to a
file containing a random printable token of at least 16 characters. The service
does not start without it.

```sh
deno run --allow-read services/deno/http-target/main.ts check-config \
  --config runners/vhttp/config.json --resources runners/vhttp/resources
```

`serve` is the default action. Readiness requires a successful HEAD request to
the configured output bucket. A MinIO bucket must exist before starting. Every
invocation requires the mounted bearer token and the three
`x-valle-principal-id`, `x-valle-space-id`, and `x-valle-deployment-id` headers.
Only Vworker should possess that token.

## Images

From the Sact root:

```sh
docker build -f services/deno/http-target/Dockerfile -t valle/vhttp:dev .
docker build -f services/deno/playwright-target/Dockerfile -t valle/vbrowser:dev .
```

The build stage resolves the committed `deno.lock` with `--frozen` and compiles
the Deno program. The HTTP image has no runtime package install. The browser
image uses the matching Playwright browser image and a compiled service
executable. Valled selects the digest-pinned image from the service descriptor;
Vworker does not download dependencies or run `deno install` per job.

Before these can be deployed through Valled, Valle Core must add the
`http_target` sealed-resource kind and its Valled provider. Today only `minio`,
`postgres`, and `clickhouse` are deployable. The Playwright pod also needs a
writable scratch mount with enough space for Chromium; the current pod template
has a read-only root filesystem. These two Valled changes are deployment
integration, not Deno worker behavior.

## Local checks

```sh
node --experimental-strip-types services/deno/tests/targets.test.mjs
```

The tests exercise binding/path validation, a real loopback HTTP fetch,
cross-origin redirect rejection, and S3-style signed object reads/writes.
`service.integration.mjs` starts the compiled HTTP service against local
fixtures when `VHTTP_BIN` names its executable. With a local Playwright Chromium
install, run:

```sh
PLAYWRIGHT_BROWSERS_PATH=/path/to/browsers \
  deno run -A -c services/deno/deno.json services/deno/tests/browser.smoke.ts
```

Both services have passed Deno type-check, frozen compilation, and
`check-config`. The HTTP service passed its full invocation test; the Playwright
capture passed a real Chromium fixture run. The final container images still
need to be built and launched where Docker is available.

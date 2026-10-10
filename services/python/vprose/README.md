# Vprose

Vprose is a resident Python service for source-backed observations and review
proposals. It never writes facts or decides whether a source's claim is true.
Vworker owns jobs, retries and result publication; Vroster routes committed
output references. The Rust Vner service remains available separately.

## What this build does

- Runs the pinned `en_core_web_sm` 3.8.0 spaCy NER model on each page of one
  canonical text artifact. The model is packaged in the container, loaded once
  per process, and stamped on the result. Its labels are model observations,
  **not** verified identities or calibrated truth scores.
- Reads a separate, immutable `prose-patterns-v1` JSON object on each job. A
  pattern set supplies bounded organization/person phrases, identifier prefixes
  and digit ranges, alias markers, NER label filters, and switches for generic
  dates, amounts and legal citations. No CH Robinson name or USDOT rule is
  embedded in service code. This version intentionally rejects arbitrary regex
  and spaCy token programs supplied by jobs.
- Uses spaCy's SpanRuler for phrase matches. It keeps overlapping pattern spans
  and model NER observations separately. It never overwrites `Doc.ents` with a
  pattern match.
- Emits exact mention spans **and review-context spans** with Unicode code-point
  offsets into the extractor-owned `canonical_text`, source page, and
  `evidence_ref`. A reviewer can highlight the exact text and read nearby prose.
  Candidate pairs mean only `mentioned_together_only`; `proposals` remains empty.
- Stamps the model, stage versions, config hash, pattern-set digest, source
  artifact and pattern artifact. One idempotency key cannot silently switch to
  a different pattern set.

The [example pattern set](../../../runners/vprose/patterns.example.json) is
investigation data, not a service default. A binding takes its pattern set in
one of two ways:

- **Pinned by the deployment** (`pinned_patterns: {contract, object}` in the
  binding): the job carries only `document-text-v1`. This is what a routed
  workflow uses, because Vroster forwards exactly one output object per route.
  The pin must be JSON inside `pattern_input`'s prefix; a job that also sends a
  pattern object is refused. The object is read and its digest (BLAKE3 or
  SHA-256) verified on **every** run.
- **Per invocation** (no pin): the job carries both `document-text-v1` and
  `prose-patterns-v1`, as before.

The output stamps `pattern_source` (the exact object read),
`pattern_input: {contract, pinned_by: "binding" | "invocation", digest}` and
`patterns_sha256`. Changing the pin changes the binding's config hash, so an
idempotency key cannot silently switch pattern sets. The returned
`prose-observations-v1` manifest is committed before Vworker receives its
reference.

## Try the complaint locally

The complaint already has a text layer. From the Sact root, use Poppler's
`pdftotext` as a temporary bridge while production PDF extraction is built:

```sh
PYTHONPATH=services/python python3 -m vprose demo-pdf \
  ../data/ch-rico/gov.uscourts.txed.249579.1.0.pdf \
  --text-output /tmp/ch-complaint-text.json \
  --patterns runners/vprose/patterns.example.json \
  --output /tmp/ch-complaint-rules.json
```

That command runs deterministic rules only. For model NER and overlapping
phrase spans, build the image and give it the canonical-text and pattern files:

```sh
./scripts/build-vprose-image.sh
mkdir -p /tmp/vprose-run
cp /tmp/ch-complaint-text.json runners/vprose/patterns.example.json /tmp/vprose-run/
podman run --rm -v /tmp/vprose-run:/work:Z -w /work \
  localhost/vprose:local python -m vprose analyze \
  /work/ch-complaint-text.json \
  --patterns /work/patterns.example.json --spacy-model en_core_web_sm \
  --output /work/ch-complaint-prose.json
```

`demo-pdf` is local test glue, not the service's PDF interface. The production
PDF extractor should emit the same canonical text and complete page map. Vprose
rejects an incomplete map; it does not call OCR or rewrite text after offsets
have been assigned. Bounding boxes are not available until the extractor
provides them. The model is trained on general web text, so legal names and
identifiers need review and evaluation against a gold set.

## Native service

Copy the example MinIO resource to its gitignored counterpart, fill in the
credentials, and provide an existing bucket and mounted bearer-token file:

```sh
cp -n runners/vprose/resources/minio-primary.example.json \
      runners/vprose/resources/minio-primary.json
PYTHONPATH=services/python python3 -m vprose check-config \
  --config runners/vprose/config.json --resources runners/vprose/resources
SACT_AUTH_TOKEN_FILE=/path/to/token PYTHONPATH=services/python \
  python3 -m vprose serve --config runners/vprose/config.json \
  --resources runners/vprose/resources
```

`POST /v1/invoke` accepts the standard authenticated Sact native invocation.
Only the deployment binding selects storage scope, model, limits and stages.
The service verifies both input digests, commits an immutable analysis blob and
conditional receipt, and returns `NativeServiceResult` with an object reference.
The service has one synchronous request loop; scale replicas by available RAM
when model stages are active. Python does not consume NATS.

Run tests with:

```sh
PYTHONPATH=services/python python3 -m unittest discover \
  -s services/python/vprose/tests -v
```

The model test runs when spaCy and `en_core_web_sm` are installed, including
inside the image (the image excludes tests; mount them):

```sh
podman run --rm --read-only -v "$PWD":/src:ro,Z -e PYTHONPATH=/app \
  -e PYTHONDONTWRITEBYTECODE=1 localhost/vprose:local \
  python -m unittest discover -s /src/services/python/vprose/tests
```

A live k3s deployment (Vworker + Vprose, sealed MinIO credentials, pinned
pattern set, routed from Vextract by Vroster) has processed the 66-page C.H.
Robinson complaint; see `valle/crates/valled/examples/ch-robinson/README.md`.
`/v1/info` reports `service_id` and `deployment_id` for Vworker's startup
handshake; the generated configuration's `service_id` is the Valang system id,
so the system must be named `vprose`.
The Python adapter does not yet emit optional progress events or hard-cancel a
CPU-bound request at the configured timeout; Vworker's deadline bounds its wait.

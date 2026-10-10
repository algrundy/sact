# Vextract

A working, bounded extraction service using **Xberg 1.2.7**, configurable field
rules and MinIO storage. Vworker owns jobs and retries; Vextract executes one
pinned recipe against one immutable input. Customer layouts belong in recipes,
not separate component crates.

## Try it now

From the Sact workspace root, with no credentials or other services:

```sh
cargo run -p vextract -- extract runners/vextract/examples/transactions.csv \
  --config runners/vextract/config.json --binding transaction-seeds \
  --output /tmp/vextract-transactions.json
```

Expected: **2 accepted records, 1 rejected record**. The synthetic sample includes
an invalid amount and `18446744073709551615`, which stays an exact integer string.
The manifest includes fields, cell evidence, normalized table structure, the source
digest, recipe digest/revision and adapter versions. Existing output files are
never overwritten; choose another output path to rerun.

For HTML/text rules:

```sh
cargo run -p vextract -- extract runners/vextract/examples/invoice.html \
  --config runners/vextract/examples/text-config.json --binding invoice \
  --output /tmp/vextract-invoice.json
```

The local command uses the same parser, executor and validation path as the
service, without loading connection resources. Its `local/input/<digest>` source
reference identifies local bytes; **it does not upload files to MinIO**.
Supported filename extensions select the MIME type; `--media-type` can override it.

## PDF text layer → `document-text-v1`

A separate `document_text` binding map reads PDF text layers into
page-addressed canonical text for Vprose. It has no recipe: the output shape is
fixed and the reader is named (`poppler-pdftotext-layout-v1`). Try it on any
PDF with a text layer (Poppler's `pdftotext`/`pdfinfo` must be installed):

```sh
cargo run -p vextract -- extract-text path/to/file.pdf \
  --config runners/vextract/examples/pdf-text-config.json --binding pdf-text \
  --output /tmp/document-text.json
```

The output carries NFC-normalized `canonical_text`, a page map whose
`start`/`end` are **Unicode code-point** offsets that partition the text
exactly, one `evidence_ref` per page (`pdf:sha256:<original>#page=N`), the
immutable source `ObjectRef` plus the original's SHA-256, and the reader
version (which includes the Poppler version) and binding digest.

Poppler runs as a child process with an empty environment, stdin-only input,
capped stdout, a per-binding time limit and kill-on-drop; `pdfinfo` supplies
the page count, which must equal the page breaks. There is **no OCR**: if any
page has no text layer the job fails with `422 ocr_required` naming the pages,
instead of producing a map with holes. Also explicit: `page_limit_exceeded`,
`content_limit_exceeded`, `parser_timeout`, `document_parse_failed`,
`unsupported_media_type` (anything but `application/pdf`). The deployable image
(`scripts/build-vextract-image.sh`) carries the binary and Poppler only. The
C.H. Robinson complaint (66 pages) extracts in well under a second and was run
through a live Valle k3s deployment; see
`valle/crates/valled/examples/ch-robinson/README.md`.

## Supported recipes and documents

| Input | Selectors | Behavior |
| --- | --- | --- |
| UTF-8 CSV / TSV | `column` | First parsed row is the header; subsequent rows are records. |
| UTF-8 HTML / XHTML | `column` or `text_pattern` | Xberg extracts tables and normalized text. |
| UTF-8 text / Markdown | `text_pattern` | One candidate record per document. |

Each recipe uses **all columns or all text patterns**. Required table headers
must exist; duplicate selected headers fail. Blank required cells, invalid values
and rows with the wrong width are rejected. Optional missing/blank cells are
omitted. All matching tables contribute records. Missing required headers produce
`table_not_found`, rather than an apparently successful empty import.

Text patterns use Rust regex syntax and require a named `(?P<value>...)` capture,
for example `Amount: (?P<value>[0-9]+)`. Missing required fields or multiple matches
reject the candidate record. Patterns apply to Xberg's normalized content.
Compile and DFA size limits bound regex construction.

Fields support strings, booleans (`true` / `false`), integer strings and decimal
strings. Surrounding whitespace is trimmed; numbers never pass through floating
point. JSON pointers, model/extension strategies, OCR and Office files are
**not enabled in this build**; PDFs use the document-text path above, not recipes. Unsupported recipes fail before service startup;
unsupported MIME types return 415.

The reader uses [Xberg's Rust API](https://docs.rs/xberg/1.2.7/xberg/) with cache
and OCR disabled. It accepts bytes, not URLs, and does not download models.

## Provenance and limits

Table evidence refers to `extracted_table_cell` elements with zero-based indexes
into `document_structure.tables[*].cells`. Text rules refer to the document's
`text` element; `extracted_text_span` offsets refer to
`document_structure.content`, **not original HTML/Markdown bytes**. Exact regex
capture highlights and original-file byte mappings are not implemented. The
immutable source reference identifies the original input. Structure and evidence
are validated before publication.

Sample limits are 10 MiB input/output, 10,000 elements and 1,000 candidate table
records. Invalid rows count toward that limit. Excess work fails instead of
silently truncating. Parser security limits and a 30-second Xberg timeout
supplement the invocation deadline. Values remain in memory; parsing is not
process-isolated. These are not hard memory/CPU sandbox guarantees for hostile
files. Split the two-million-row seed export into batches before extraction.

Rejects currently have counts and stable diagnostic codes, not individual
rejection exports. A completed manifest can contain zero accepted records;
consumers should inspect its counts and diagnostics.

## Service setup

```sh
cp -n runners/vextract/resources/minio-primary.example.json \
      runners/vextract/resources/minio-primary.json
# Edit the ignored resource copy and provision the configured bucket.
cargo run -p vextract -- check-config \
  --config runners/vextract/config.json --resources runners/vextract/resources

# Use your existing mounted bearer-token file.
export SACT_AUTH_TOKEN_FILE=/path/to/token
cargo run -p vextract -- serve \
  --config runners/vextract/config.json --resources runners/vextract/resources
```

`check-config` validates recipes/resources, not connectivity. `serve` assembles
Xberg, rules and MinIO for every binding. Startup checks bucket accessibility
with a 30-second deadline; it does not create buckets or prove write permissions.
The shared runtime supplies health/readiness, concurrency, timeouts and graceful
drain. `/v1/invoke` accepts the Sact native invocation contract; `/v1/info`
describes the assembly.

A mounted bearer token authenticates the worker; it asserts principal, space and
deployment via the standard Sact identity headers. Principal and space use
Valle's token grammar (which allows `:`): Vworker sends public jobs as
`valle:vworker` in space `valle:public`, so a public binding's `space_id` is
`valle:public`. `/v1/info` includes `service_id` and `deployment_id`, which
Vworker checks at startup. Bindings pin space, execution
scope, contracts, recipe and allowed object prefixes. Requests contain immutable
input references, not recipes, credentials or arbitrary URLs. This is a trusted
worker boundary, not a completed multitenant identity service.

## Storage and replay

The MinIO adapter verifies input length and BLAKE3 integrity. It writes immutable
JSON manifests under `<output-prefix>/blobs/<digest>.json`, then receipts under
`<output-prefix>/commits/<key>.json`. Both use `If-None-Match: *`; the object store
must support conditional writes. Success requires commit reconciliation. Partial
failures can leave unreferenced blobs; garbage collection is not implemented.

Commit keys include deployment, space, binding and invocation idempotency key.
Fingerprints include source, recipe digest, execution scope, contracts and adapter
versions. Replays verify the committed manifest and skip parsing. Conflicting key
reuse fails; concurrent identical commits converge. Concurrent jobs can still
both compute before committing—there is no execution lease. Vdupe retains
responsibility for cross-job fetch deduplication.

## Verification

```sh
cargo run -p vextract -- check-recipe runners/vextract/recipe.json
cargo test -p vextract
cargo clippy -p vextract --all-targets --no-deps -- -D warnings
```

Tests cover actual parsing, exact amounts, provenance, multiline CSV, TSV, HTML,
Markdown, text, invalid selectors, ambiguity, limits and authority. Storage tests
use a local S3 HTTP fixture for conditional writes, concurrent commits, lost
acknowledgments, corrupt/missing blobs and native HTTP extraction/replay. They do
not establish compatibility with a running MinIO deployment or a live Vworker.

For a **disposable** MinIO server using user `vextract-test` and password
`vextract-test-only-password`, the opt-in test is:

```sh
VEXTRACT_TEST_MINIO_ENDPOINT=http://127.0.0.1:59003 \
  cargo test -p vextract --test storage live_minio_round_trip -- --ignored
```

It creates a unique test bucket and removes it on success. After a failure, remove
that bucket or discard the disposable server. Live MinIO verification was not run
here because the container registries denied the image downloads.

## Next slices

- The Vworker → Vextract flow is proven for the PDF text path on k3s; the
  recipe (CSV/HTML) path has not been run through a live deployment yet.
- Add streaming batches, paged manifests and per-record rejection details.
- Enable additional Xberg formats with representative fixtures and appropriate isolation.
- Add Vux recipe preview: source → configure fields → inspect evidence → save recipe.
- Add pinned model profiles/extensions where rules are insufficient.
- Separate a standalone library after the interface stabilizes. It currently
  inherits Sact's workspace license; publication requires an explicit license choice.

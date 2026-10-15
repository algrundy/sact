# Vner

Vner is the Sact resident service for named-entity recognition. It ports the
old Gumner tokenizer, ONNX token classifier, and BIO span reconstruction. Vworker
owns jobs and retries; Vner reads a pinned text-segment object and publishes an
immutable mention manifest. Mentions are **candidate text observations**, not
resolved entities or true claims.

## Local inference

From the Sact root:

```sh
./scripts/fetch-vner-model.sh
cargo run -p vner -- extract runners/vner/sample-input.json \
  --config runners/vner/config.json --binding document-mentions \
  --models models --output /tmp/vner-sample.json
```

The model is [dslim/distilbert-NER](https://huggingface.co/dslim/distilbert-NER)
(Apache 2.0), pinned to commit `dfa2838a127384aabb82ed7719e16dab84c42a2a`.
The script verifies all three downloaded files by SHA-256. Model assets are
ignored by Git. `config.json` pins their combined BLAKE3 digest, so replacing a
model requires a new configuration revision. Other token-classification ONNX
models can be used when they expose `input_ids`, `attention_mask`, optionally
`token_type_ids`, and `[batch, seq, labels]` logits with a BIO `id2label` map.

The sample returns organization and location mentions. The generic news-trained
model may split or misclassify freight-company names such as `C.H. Robinson`;
entity resolution and human review are separate steps. `confidence` is the model's
token score, not the likelihood that a claim about the entity is true.

## Service contract

`check-config` and `serve` use Sact's common configuration, mounted MinIO
resource, bearer token, health/readiness, timeout, admission, and drain behavior:

```sh
cp -n runners/vner/resources/minio-primary.example.json \
      runners/vner/resources/minio-primary.json
# Edit the ignored resource copy for a real MinIO bucket.
cargo run -p vner -- check-config \
  --config runners/vner/config.json --resources runners/vner/resources --models models
SACT_AUTH_TOKEN_FILE=/path/to/mounted-token cargo run -p vner -- serve \
  --config runners/vner/config.json --resources runners/vner/resources --models models
```

`POST /v1/invoke` accepts the standard `NativeServiceInvocation` with one
`application/json`, BLAKE3-addressed input under the configured `ner-inputs`
object prefix and the `text-segments-v1` contract. The JSON has `artifact_id`,
`document_id`, `observed_at`, and nonempty `segments` with `segment_id`, `text`,
`evidence_ref`, and optional `properties_json`; see
[`runners/vner/sample-input.json`](../../../runners/vner/sample-input.json).
The caller cannot choose a model, bucket, URL, credential, output destination,
space, or execution scope. The response contains an `ner-mentions-v1` object
reference; its immutable JSON manifest includes source, model identity/digest,
document ID, and mentions. Replaying an idempotency key reconciles the commit.

Offsets are UTF-8 **byte offsets within each input segment**, not original PDF
or HTML coordinates. Keep the segment's evidence reference back to the source.
A segment that exceeds the model's token limit fails visibly; Vextract or a
later transform must split long pages into bounded paragraphs. Vner does not
fetch documents, extract PDF text, resolve carrier identities, or write facts.

The worker's mounted token authenticates the call; `x-valle-*` headers provide
principal, space, and deployment. Startup fails without the token, model files,
or required resource. Readiness checks the configured MinIO buckets. No source
text, mentions, model path, or credentials are logged on request handling.

## Image

`./scripts/build-vner-image.sh` stages only Vner, Sact runtime, Valle core, and
the pinned model, then builds `localhost/vner:local` with Podman. Set
`CONTAINER_BUILDER=docker` to use Docker. The image starts `vner serve` and
expects the standard configuration/resource/token mounts. The model is baked
into the image; its digest remains deployment-pinned in the config.

## Verification

```sh
cargo test -p vner
cargo clippy -p vner --all-targets --no-deps -- -D warnings
```

Tests cover span offsets, input bounds, stable model-specific IDs, and the
application contract. The local sample runs real ONNX inference. A live MinIO +
Vworker deployment still needs an integration run in the target environment.

## Feature-disabled development

The `vner` executable requires the default `onnx` feature. To work on contracts
and fixture backends without ONNX Runtime or model downloads, use:

```sh
cargo check --locked -p vner --no-default-features --all-targets
cargo test --locked -p vner --no-default-features
```

These commands build the library and its fixture tests; they intentionally do
not build the model-backed executable. Use the default feature set for `serve`.
Principal and space identities use Valle's namespaced token grammar, including
`valle:vworker` and `valle:public`; binding and resource ids remain stricter.

# Deploy Sact services through Valle and run them from Vux

Sact supplies versioned service images and configuration schemas. Valled
validates a saved Vux pipeline, stages its runners, and promotes the deployment
when they are healthy. For an in-cluster native service, each runner has a
Vworker container and the Sact service in the same pod. Vworker invokes it
over localhost with the mounted service token.

## Prepare a service for the catalog

1. **Test the release.** Run its service and contract tests. Use the service's
   `check-config` command with its local runner config and development
   resources where provided. Check the accepted and emitted contracts, readiness,
   and replay against the pinned input. See the
   [native service contract](native-service-contract.md).
2. **Build and publish the image.** From the Sact root, use the checked-in
   build entry point. Push to a registry the k3s nodes can pull from. Record
   the digest of the pushed manifest and use it in the descriptor. Verify the
   image starts as the non-root UID/GID the dev pod specifies (`10001:10001`).

   | Service | Build from the Sact root | Configuration schema |
   | --- | --- | --- |
   | Vextract | `scripts/build-vextract-image.sh` | [vextract 0.2.0](../schemas/vextract-0.2.0.config.schema.json) |
   | Vprose | `scripts/build-vprose-image.sh` | [vprose 0.2.0](../schemas/vprose-0.2.0.config.schema.json) |
   | Vhttp | `podman build -f services/node/http-target/Dockerfile -t localhost/vhttp:local .` | [vhttp 0.1.0](../schemas/vhttp-0.1.0.config.schema.json) |

   On the prepared local stack, this example publishes Vhttp and writes the
   registry digest to `vhttp.digest`. The local registry must already be running.

   ```sh
   podman tag localhost/vhttp:local localhost:5000/sact/vhttp:dev
   podman push --tls-verify=false --digestfile vhttp.digest localhost:5000/sact/vhttp:dev
   ```

3. **Publish the schema and any required assets.** In the configured Valle dev
   environment, upload the exact JSON schema with `valled dev-ingress upload`.
   For Vhttp use bucket `valle-components`, prefix `schemas/vhttp/0.1.0`,
   extension `.json`, media type `application/schema+json`, contract
   `service-config-schema`, and the file's SHA-256 as `--expect-sha256`. Use
   `.typed_object_ref.object` from the receipt as `configuration_schema`.
   Publish pinned assets separately. Vprose, for example, needs its pattern
   set in object storage as well as the model packaged in the image.
4. **Register the descriptor and resources in Valle.** Use the release's exact
   service ID and version, repository and manifest digest, executable and
   arguments, configured HTTP port, health endpoints, accepted/emitted
   contracts, schema reference and required resource kinds. Declare the
   settings the builder supplies in `catalog.configuration`. Vextract uses
   the `document_text` object setting. Valled still checks the full generated
   configuration against the pinned schema.

   Merge the descriptor into the existing
   `VALLED_NATIVE_SERVICE_DESCRIPTORS_JSON` array. On the prepared k3s stack
   that array comes from `valle-valled-env`. Valled loads it on startup. VAPI
   reads the same descriptor set through `VAPI_NATIVE_SERVICE_DESCRIPTORS_FILE`
   when the Valle launcher starts. The Valle pack must also name the exact
   service ID and version for it to appear in Vux. The Investigation pack
   currently includes `sact.vextract@0.2.0`. Adding the remaining services to
   that pack is part of the full pipeline work.

   Configure connection IDs in the pipeline and provision their resources
   through Valled's sealed service resources. Vextract needs MinIO. Vhttp
   also needs an `http_target` resource that pins the allowed origin. The
   current controller uses `VALLED_SERVICE_RESOURCES_FILE`,
   `VALLED_SERVICE_RECIPIENT_KEY_ID`, and `VALLED_SERVICE_RECIPIENT_KEYS_JSON`.
   Keep the private identity and credentials in the runtime secrets. The
   descriptor and saved pipeline carry IDs and policy.

## Run the verified PDF extraction path

1. Start the prepared local stack with `run-valle.sh` from the Valle checkout.
2. In a fresh **Investigation** workspace, open **Pipeline draft** and choose
   **Start PDF pipeline → Deploy**. In **Pipeline status**, wait for
   **active · healthy** and confirm that the Vextract runner is healthy.
3. Import a small text-layer PDF in **Sources**. In the same draft's **Inputs**
   panel, choose the file and click **Run PDF in this pipeline**.
4. Check the admission receipt. Its deployment ID, execution ID and job ID
   identify the work. Repeating the same run on that deployment should return
   the same job. The deployed extractor should write a `document-text-v1`
   object with the original PDF digest and page map.

This was verified with a nine-page PDF in a fresh workspace, including replay.
Vux currently shows admission. For completion, verify the worker result and the
immutable text object in Valle. Automatic result display in Vux remains open.
The older Valle deployment and proof scripts are useful for inspecting the
backend and recovering a failed run. Use the saved Vux pipeline to deploy and
run the user workflow.

## First full pipeline target

Use the Texas Ethics Commission's two filings for filer `00019652`. Both
were downloaded directly and their page-two contribution balances were read
from the PDF text. Use one sealed HTTPS origin
`https://prd.tecprd.ethicsefile.com` and allow GET on only these two paths.

| Filing | Exact path | Expected reported contribution balance |
| --- | --- | --- |
| [101040189](https://prd.tecprd.ethicsefile.com/public/cf/2026/pdfs/ScrubbedReport_101040189.PDF#page=2) | `/public/cf/2026/pdfs/ScrubbedReport_101040189.PDF` | USD 569,675.55, page 2 |
| [101035303](https://prd.tecprd.ethicsefile.com/public/cf/2026/pdfs/ScrubbedReport_101035303.PDF#page=2) | `/public/cf/2026/pdfs/ScrubbedReport_101035303.PDF` | USD 612,268.31, page 2 |

For each path, submit an immutable `target-job-v1` with `schema_version: 1`,
`method: "GET"` and the exact `path`. Enable Vhttp's `document_pdf` binding.
It publishes the capture and the verified original PDF. The first run should
use only filing `101040189`.

```text
Vux Run → Vhttp → Vextract ┬→ Vprose → source-backed observations
                           └→ Texas cover-sheet parser → Vtransform → reported fact
```

- **Acquire and route.** Add Vhttp and Vprose to the Investigation catalog,
  supply their schema-valid settings, and let Vux submit the bounded target
  job. Valle must start Vroster with the same deployment so it can route and
  catalog outputs. The earlier GovInfo backend proof used a script to start
  that router. Vux's current run button accepts an imported PDF.
- **Branch once after extraction.** Route the same `document-text-v1` object
  to Vprose and to a deterministic cover-sheet parser to be implemented. The
  finance branch emits a typed row with the filing ID, reporting period,
  amount in cents, currency, original PDF digest, and page/span evidence.
  Vtransform uses a finance definition whose revision Valled pins on admission.
  Verify both branch receipts reference the same input and execution, and have
  distinct downstream job IDs. Wallace should retrieve the stored unreviewed
  assertion with its source citation.
- **Repeat with a two-item manifest.** Once one filing passes, run these two
  exact jobs through the same deployment. Give each item a stable key within
  that deployment. Stop after two items, surface per-item failures, and
  verify that retrying either item adds no duplicate assertion. This tests
  bounded iteration over inputs. The two filings must retain distinct source
  and fact identities.

## Feedback loop acceptance

Vroster supports direct fan-out. Valled rejects all-direct cycles and currently
blocks dedupe delivery at deployment, so the two-item run above can ship
without a return edge. For a later true loop, use a controlled paginated
source fixture with two distinct cursors followed by a repeated cursor. An
explicit return route should admit each new cursor once, terminate on repeat
or exhaustion, and enforce a hard iteration cap. Prove that the recorded
outputs survive replay and that no extra request is made after termination.

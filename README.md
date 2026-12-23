Services that were made for valle (abandoned)


# Sact

For implementation entry points, contracts, tests and current gaps, start with
the [functionality and code map](docs/code-map.md).

For vrf acquisition service, see [Vrf acquisition service](services/rust/vrf/README.md).

For service registration, the verified Vux workflow, and the first full
pipeline targets, see [Deploy and run Sact services](docs/deploy.md).

Sact is the authoring workspace for resident Valle services. A service takes
code, becomes a long-lived process that Valled deploys and health-checks, and
writes its results out to the broader Valle system.

## Layout

```text
crates/
  sact-runtime/   the shared native-service contract: configuration, resources,
                  lifecycle, health, drain, errors, progress
docs/
  native-service-contract.md   the same contract, written for any language
runners/
  vwriter/        local mirror of what Valled mounts in production
  vreader/
  vtrace/
  vextract/
  vner/
  vprose/
services/
  rust/
    vwriter/      policy-gated uploads and durable writes
    vreader/      policy-gated object and database reads
    vtrace/       on-demand Solana transaction extraction into facts
    vextract/     recipe-driven document extraction with Xberg
    vner/         ONNX named-entity recognition over source-backed text segments
  python/         Python native-service guidance and Vprose
  go/             Go toolchain guidance and future services
wit/              component-ABI ownership notes
```

## Vextract

[Vextract](services/rust/vextract/README.md) runs configurable recipes using Xberg,
deterministic column/text rules and MinIO storage. Vworker owns jobs; Vextract
owns bounded parsing, field evidence and durable manifest commits. Try it locally:

```sh
cargo run -p vextract -- extract runners/vextract/examples/transactions.csv --config runners/vextract/config.json --binding transaction-seeds --output /tmp/vextract-transactions.json
```

The synthetic sample produces two accepted records and one rejection. This build
supports UTF-8 CSV/TSV, text, Markdown and HTML recipes, plus a bounded PDF
text-layer path that emits page-addressed `document-text-v1` for Vprose (no OCR:
scanned pages fail with `ocr_required`). Streaming bulk imports remain future work. See the service README for setup and verification limits.

## Vner

[Vner](services/rust/vner/README.md) runs a pinned ONNX token-classification
model over bounded text segments and publishes source-backed mention manifests.
It is a candidate-generation step after document text extraction, not entity
resolution or claim verification. The sample model can be downloaded and tried
locally with `./scripts/fetch-vner-model.sh`.

## Vprose

[Vprose](services/python/vprose/README.md) is a Python native service for
source-backed document observations and eventual review proposals. It runs a
pinned spaCy NER model alongside versioned, per-job pattern artifacts and
deterministic structure rules. Exact mention and context spans point back to
source pages. Co-mentions do not establish relationships or facts. The Rust
Vner service remains available separately.

## The contract

Every Sact service — whatever it does, and eventually whatever language it is
written in — presents the same surface to Valled:

- **One configuration file** at a standard location, carrying permissions,
  limits, and resource *identifiers*. Never a credential, never an endpoint.
- **A separate resource directory**, mounted on an in-memory volume in
  production, holding the credentials those identifiers resolve to.
- **`/health/live` and `/health/ready`**, where readiness means "send this
  replica new work" rather than "this process is running".
- **A drain on `SIGTERM`**: readiness goes false, new work is refused, running
  work finishes inside a bounded grace window.
- **One error shape** on the wire, with a stable code, a retry disposition, and
  a request id that ties a caller's failure to an operator's log line.
- **Optional progress**, capped by the deployment, that can never fail the work
  it describes.

`crates/sact-runtime` is the Rust implementation.
[`docs/native-service-contract.md`](docs/native-service-contract.md) is the
language-neutral specification; a Go or Python service implements that document
rather than the crate.

Note that this is not the same contract as `wit/`. That one governs the
WebAssembly component ABI Vworker uses for guest code. This one governs a native
service process.

## Running the services

```sh
cargo test --workspace
```

Real resource files are gitignored, so bootstrap them once from the committed
templates:

```sh
for service in vwriter vreader vtrace; do
  for template in runners/"$service"/resources/*.example.json; do
    cp -n "$template" "${template%.example.json}.json"
  done
done
```

Then validate a revision, or run it:

```sh
cargo run -p vwriter -- check-config \
  --config ./runners/vwriter/config.json \
  --resources ./runners/vwriter/resources

cargo run -p vwriter -- serve \
  --config ./runners/vwriter/config.json \
  --resources ./runners/vwriter/resources
```

`check-config` resolves every `connection_id`, validates every limit, and exits
nonzero if the revision is not viable. `serve` opens its listener while still
reporting unready, probes its backends, and only then accepts traffic.

Every service takes the same two flags, and all of them default to the
container paths (`/run/valle/config/service.json` and `/run/valle/resources`)
so a deployed container needs no arguments at all.

## Vtrace

Vtrace is the Solana extraction service. An investigator names an address; it
walks that address's transaction history, decodes the SPL Token instructions
with [Carbon](https://github.com/sevenlabs-hq/carbon), and writes each transfer
out as a row of `gumpla.facts`:

```text
POST /v1/traces { binding_id, contract, address }
    ↓
DataSource  ─── paginated RPC backfill today; Yellowstone gRPC later
    ↓  SourceEvent::Transaction(RawTransaction)
Carbon TokenProgramDecoder
    ↓  DecodedTransfer
fact mapping ─▶ valle_core::facts::Fact
    ↓
FactSink ─── DirectClickhouseSink, until Vwriter can take the write
```

The datasource boundary is the point of the design. Everything below
`DataSource` is written against `RawTransaction`, a normalized transaction that
carries no trace of how it was obtained, so adding a streaming source means
writing one adapter and one config variant — the decode and fact-mapping stages
do not change and cannot tell the difference. `FixtureDataSource` is the same
boundary used from the other side, and it is how the pipeline is tested end to
end without a network.

The row shape is not Vtrace's. `Fact` lives in `valle_core::facts`, bound to
`sql/newsch/facts.sql`, because every service that records knowledge writes the
same row — and because getting a `DateTime64(3)` rendered correctly is a thing
to solve once rather than once per service. `derive_fact_id` is there for the
same reason: two producers that reach the same underlying fact have to agree on
its id or deduplication has nothing to work with.

`DirectClickhouseSink` is named for what it is. Vwriter owns durable writes in
Valle; this sink opens its own connection and bypasses it, because Vwriter's
batch endpoint and ClickHouse backend do not exist yet and an extraction
service that emitted nothing until they did would be unprovable. It is generic
over the row rather than tied to `Fact`, so a service emitting some other shape
reuses it. `FactSink` is the seam a Vwriter-routed sink drops into when there
is one; the application above it does not change.

A trace is bounded. The binding pins a signature ceiling; an address with more
history than that returns `state: "partial"` and a `next_cursor` to resume
from, in the same way a Vreader page returns a cursor. The service does not
hold a request open for an unpredictable length of time, and it is not a bulk
indexer.

Vtrace does not deduplicate yet. Two traces that overlap re-emit the same
transfer, deliberately — but `fact_id` is derived from the transfer's on-chain
identity rather than generated, so the duplicates are byte-identical apart from
`observed_at` and collapse cleanly once vdupe is wired in.

Live checks against a real endpoint are ignored by default:

```sh
cargo test -p vtrace --test rpc_live -- --ignored --test-threads=1 --nocapture
```

Set `VTRACE_RPC_ENDPOINT` to a provider endpoint; the public mainnet endpoint
allows too few requests per window to be a dependable check.

## Authority boundary

```text
request selects a binding
    ↓
configuration selects connection_id, bucket, and prefix
    ↓
resource file resolves connection_id to credentials
```

Nothing flows the other way. A request can never name an endpoint, a credential,
a bucket, a prefix, or a resource-file path, so a caller cannot widen its own
authority by crafting a request.

Vwriter, Vreader, and Vtrace define deployment-pinned plans, safe request and
result types, failure classifications, authorization ports, and backend ports.
They deliberately contain no credentials, no arbitrary SQL, no caller-selected
buckets, no caller-selected tables, and no caller-selected RPC endpoints.

The test/default authenticator refuses everything. The Vreader and Vwriter
`serve` binaries load a deployment-scoped mounted token instead. VGate-backed
user authorization remains future work; a pod being ready does not by itself
grant VAPI or Vux permission to call it.

### Resource kinds

`ResourceKind` in `sact-runtime` is a superset of `ServiceResourceKind` in
Valle Core, which is the closed enum Valled seals and mounts against. Every
kind Valled can seal converts back through `ResourceKind::deployable()`.

`solana_rpc` is currently the one kind that does not. Vtrace needs it because a
provider's RPC URL usually carries the API key and is therefore a credential,
but Valle Core does not name that family yet. Vtrace runs locally against a
`solana_rpc` resource today; **a real deployment cannot mount one until
`ServiceResourceKind` gains the variant.** The conversion returning `None` is
the reminder, and it is deliberately a type-level one rather than a comment.

## Intended data paths

Large uploads keep bytes out of VAPI and Vwriter:

```text
Vux -> VAPI -> Vwriter: authorize and begin upload
Vwriter -> Vux: scoped multipart URLs
Vux -> MinIO: upload parts directly
Vux -> VAPI -> Vwriter: finalize
Vwriter: verify, detect format, publish immutable ObjectRef
```

Pipeline reads and writes pass immutable references:

```text
Vworker -> Vreader(binding, request) -> pinned source -> ObjectRef/page
Vworker -> Vwriter(binding, ObjectRef) -> pinned destination -> receipt
```

Valled owns placement, replica policy, sealed resource configuration, and NATS
topology. VGate authorizes releases and resources. Snoop receives mandatory
lifecycle/security events and optional coarse progress.

## Repository bootstrap

The sections below are the original GitLab bootstrap notes. They can be removed
once repository CI and contribution guidance are established.

## Add your files

* [Create](https://docs.gitlab.com/user/project/repository/web_editor/#create-a-file) or [upload](https://docs.gitlab.com/user/project/repository/web_editor/#upload-a-file) files
* [Add files using the command line](https://docs.gitlab.com/topics/git/add_files/#add-files-to-a-git-repository) or push an existing Git repository with the following command:

```
cd existing_repo
git remote add origin https://gitlab.com/algrundy/sact.git
git branch -M main
git push -uf origin main
```

## Integrate with your tools

* [Set up project integrations](https://gitlab.com/algrundy/sact/-/settings/integrations)

## Collaborate with your team

* [Invite team members and collaborators](https://docs.gitlab.com/user/project/members/)
* [Create a new merge request](https://docs.gitlab.com/user/project/merge_requests/creating_merge_requests/)
* [Automatically close issues from merge requests](https://docs.gitlab.com/user/project/issues/managing_issues/#closing-issues-automatically)
* [Enable merge request approvals](https://docs.gitlab.com/user/project/merge_requests/approvals/)
* [Set auto-merge](https://docs.gitlab.com/user/project/merge_requests/auto_merge/)

## Test and Deploy

Use the built-in continuous integration in GitLab.

* [Get started with GitLab CI/CD](https://docs.gitlab.com/ci/quick_start/)
* [Analyze your code for known vulnerabilities with Static Application Security Testing (SAST)](https://docs.gitlab.com/user/application_security/sast/)
* [Deploy to Kubernetes, Amazon EC2, or Amazon ECS using Auto Deploy](https://docs.gitlab.com/topics/autodevops/requirements/)
* [Use pull-based deployments for improved Kubernetes management](https://docs.gitlab.com/user/clusters/agent/)
* [Set up protected environments](https://docs.gitlab.com/ci/environments/protected_environments/)

***

# Editing this README

When you're ready to make this README your own, just edit this file and use the handy template below (or feel free to structure it however you want - this is just a starting point!). Thanks to [makeareadme.com](https://www.makeareadme.com/) for this template.

## Suggestions for a good README

Every project is different, so consider which of these sections apply to yours. The sections used in the template are suggestions for most open source projects. Also keep in mind that while a README can be too long and detailed, too long is better than too short. If you think your README is too long, consider utilizing another form of documentation rather than cutting out information.

## Name
Choose a self-explaining name for your project.

## Description
Let people know what your project can do specifically. Provide context and add a link to any reference visitors might be unfamiliar with. A list of Features or a Background subsection can also be added here. If there are alternatives to your project, this is a good place to list differentiating factors.

## Badges
On some READMEs, you may see small images that convey metadata, such as whether or not all the tests are passing for the project. You can use Shields to add some to your README. Many services also have instructions for adding a badge.

## Visuals
Depending on what you are making, it can be a good idea to include screenshots or even a video (you'll frequently see GIFs rather than actual videos). Tools like ttygif can help, but check out Asciinema for a more sophisticated method.

## Installation
Within a particular ecosystem, there may be a common way of installing things, such as using Yarn, NuGet, or Homebrew. However, consider the possibility that whoever is reading your README is a novice and would like more guidance. Listing specific steps helps remove ambiguity and gets people to using your project as quickly as possible. If it only runs in a specific context like a particular programming language version or operating system or has dependencies that have to be installed manually, also add a Requirements subsection.

## Usage
Use examples liberally, and show the expected output if you can. It's helpful to have inline the smallest example of usage that you can demonstrate, while providing links to more sophisticated examples if they are too long to reasonably include in the README.

## Support
Tell people where they can go to for help. It can be any combination of an issue tracker, a chat room, an email address, etc.

## Roadmap
If you have ideas for releases in the future, it is a good idea to list them in the README.

## Contributing
State if you are open to contributions and what your requirements are for accepting them.

For people who want to make changes to your project, it's helpful to have some documentation on how to get started. Perhaps there is a script that they should run or some environment variables that they need to set. Make these steps explicit. These instructions could also be useful to your future self.

You can also document commands to lint the code or run tests. These steps help to ensure high code quality and reduce the likelihood that the changes inadvertently break something. Having instructions for running tests is especially helpful if it requires external setup, such as starting a Selenium server for testing in a browser.

## Authors and acknowledgment
Show your appreciation to those who have contributed to the project.

## License
For open source projects, say how it is licensed.

## Project status
If you have run out of energy or time for your project, put a note at the top of the README saying that development has slowed down or stopped completely. Someone may choose to fork your project or volunteer to step in as a maintainer or owner, allowing your project to keep going. You can also make an explicit request for maintainers.

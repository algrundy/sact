# Vrf

A bounded, receive-only Sact native service. `sact-runtime` owns configuration,
authentication helpers, health, admission and drain. Vworker owns jobs. Vact
owns replayable DSP and comparison. Valle and Eli need no changes.

## Build and fixture verification

Keep Sact, Vact and Valle as sibling repositories. Default builds require
SoapySDR development libraries and a C/C++ toolchain. The relevant SoapyHackRF
or SoapyRTLSDR plugin is required only for that hardware backend.

```sh
cargo build --locked -p vrf
cargo test --locked -p vrf -p sact-runtime
cargo run --locked -p vrf -- fixture-demo --output /tmp/vrf-demo
```

The demo runs synthetic acquisition in the same supervised process boundary
used by hardware. It produces three captures, analyses, a baseline comparison
and a bounded follow-up. It uses no radio or external storage. Its direct
library analysis is complemented by Vact's `scripts/check-rf.sh`, which executes
the built Wasm components through the production ABI.

`cargo check --locked -p vrf --no-default-features` supports fixture-only hosts
without SDR libraries. Such builds reject hardware operations explicitly.

## HackRF first

1. Install a HackRF Pro-compatible libhackrf/tool version, SoapySDR, and the
   SoapyHackRF plugin. Verify their compatibility with the actual hardware and
   firmware. No firmware update is performed by Vrf.
2. Configure USB permissions for the account running Vrf. Do not make a broadly
   privileged container the default setup.
3. Run `cargo run -p vrf -- discover --backend hackrf`. This enumerates devices
   and opens them briefly to report stable serials and gain-stage names; it
   does not acquire samples. Use the same `--state-dir` as the service if changed.
4. Copy `runners/vrf/config.json` to a local configuration. Change the fixture
   binding to `backend: hackrf`, set the actual serial, and pin every gain stage
   reported by discovery. Gain-stage names must match the installed plugin.
   Set the permitted band, supported sample rate, bandwidth, byte/sample and
   duration ceilings. The complete sampled span must fit inside the band.
5. Make a bounded request like `runners/vrf/request.example.json`, adjusted to
   the configured band and rate. Choose a sample count suited to Vact's FFT
   size/window limit. One center is a fixed capture; several ordered centers
   are a sequential scan.
6. Run the local smoke command, with a new output directory:

```sh
bash runners/vrf/smoke-test.sh /path/to/local-config.json fixture /path/to/request.json /tmp/hackrf-observation-1
```

The command validates the binding and request before touching hardware. It
writes binary IQ and manifests to the new output directory. Its ObjectRefs use
`store_id: local-cli`, with files at `OUTPUT/BUCKET/OBJECT_KEY`; they do not claim
those bytes have been uploaded to MinIO. To ingest them remotely, use the existing
upload path and publish a manifest with the resulting immutable reference.

Gain auto-control is disabled when supported. All exposed gain stages must be
pinned. Sample rate, tuned frequency, bandwidth and gains are read back.
Unsupported settings, timeouts, overflows, disconnects and read failures fail
the capture; they never report clean evidence. No known-partial result is
currently committed. Host timestamps bracket delivered sample acquisition;
they are not hardware clock timestamps. Sequential scan gaps are explicit
through separate segment manifests. IQ is normalized interleaved little-endian
float32, I followed by Q, as returned by Soapy CF32.

## Native service

Set up real, gitignored resource files from the committed examples. Do not
leave the existing empty `minio-primary.json` in place: populate it locally with
actual credentials. Examples are skipped by the runtime resource loader.
The configured bucket must already exist.

```sh
cargo run --locked -p vrf -- check-config --config runners/vrf/config.json --resources runners/vrf/resources
SACT_AUTH_TOKEN_FILE=/path/to/mounted-token cargo run --locked -p vrf -- serve --config runners/vrf/config.json --resources runners/vrf/resources
```

The mounted token must meet Sact's existing requirements. Production invocation
is the existing `/v1/invoke` protocol with deployment/principal/space headers.
Exactly one typed immutable `rf.capture-request.v1` JSON object is accepted.
The service checks its permitted input scope, size and BLAKE3 digest. Requests
select a binding; they cannot supply devices, gain stages, credentials, endpoints
or object destinations. Each segment emits a manifest plus its IQ reference.
Those evidence objects are committed before the invocation receipt is reported.
The capture manifest includes job, execution and trace identity.

MinIO conditional writes reserve the idempotency key before acquisition.
Committed retries return the same references. Reusing a key with different
input evidence returns `idempotency_conflict`. A reservation without a receipt
returns `capture_uncertain`; it never triggers another physical measurement.
The current implementation conservatively leaves reservations after acquisition
or storage failures. Reconcile externally or explicitly request a new observation
with a new key. Do not delete reservations automatically as a retry strategy.

## Device lifetime and placement

All Vrf processes on one receiver machine must share a trusted `--state-dir`
(default `/tmp/vrf`) for device locking. Use a persistent local directory for
service operation and a shared mount if containers access the same receiver.
Locks use a stable inode and an OS advisory lock; arbitrary non-Vrf software
is not covered by that advisory convention. No active radio program should
share the configured device.

Acquisition is isolated in a child process. Cancellation or timeout kills and
reaps it before releasing device ownership. Linux also arranges parent-death
termination; an inherited lock descriptor covers the child lifetime. Private
worker diagnostics are attached to the service error for operator logs.

A local process on the receiver machine is the first deployment target. USB
placement and mounts in Valled's deployment renderer remain separate work;
this change does not add Kubernetes device support or service release catalog
registration. Hardware discovery, live capture, and a real MinIO deployment
need operator smoke verification. Automated tests cover fixtures, bounded
scans, authentication, idempotency, storage failure, cross-process locks,
timeout/cancellation and the production S3 adapter against an isolated loopback
S3 fixture. No model or agent framework is included.

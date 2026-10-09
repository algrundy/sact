# Python services

Python services belong here after the Rust vertical slice proves the runtime
contract. They must compile to a WebAssembly component and implement the exact
canonical WIT published with the release, normally using `componentize-py`.

Do not copy the WIT into this directory. Resolve it from the canonical Vact
source during development and publish its content-addressed bytes with the
artifact. A Python implementation must pass the same conformance fixtures,
limits, capability checks, and failure semantics as the Rust implementation.

## Native services

A Python service that runs as a long-lived process rather than a guest component
implements
[`docs/native-service-contract.md`](../../docs/native-service-contract.md)
instead: the same configuration file, the same resource directory, the same
health endpoints, the same drain behavior, the same error body, and the same
progress model as Vwriter and Vreader.

The configuration format is deliberately language-neutral. `runners/<service>/`
holds a real example, and the two shipped Rust services are the reference
implementation of the behavior around it. Implement the document, not the
`sact-runtime` crate.

[Vprose](vprose/README.md) is the first Python resident service. It runs
synchronously behind Vworker's native-service lane, with Vroster handling
durable output routing. Its spaCy model and separately supplied pattern sets
emit source-backed observations, not verified relationships or facts.

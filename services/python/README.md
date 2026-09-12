# Python services

Python services belong here after the Rust vertical slice proves the runtime
contract. They must compile to a WebAssembly component and implement the exact
canonical WIT published with the release, normally using `componentize-py`.

Do not copy the WIT into this directory. Resolve it from the canonical Vact
source during development and publish its content-addressed bytes with the
artifact. A Python implementation must pass the same conformance fixtures,
limits, capability checks, and failure semantics as the Rust implementation.

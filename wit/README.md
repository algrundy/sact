# WIT ownership

There is intentionally no duplicated service WIT here.

Vworker currently runs resident services through the same
`valle:vact@1.0.0` component contract used for job components. Its canonical
source is `../../vact/wit/component-v1.wit`, and Vact publishes the exact WIT
bytes alongside each signed Wasm artifact.

If resident initialization, readiness, flush, or shutdown requires a distinct
ABI, change Vworker and the canonical contract together. Only then should Sact
gain a new versioned WIT package. Language bindings must always be generated
from that one source rather than checked in as divergent copies.

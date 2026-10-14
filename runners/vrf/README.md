# Local Vrf runner

See `../../services/rust/vrf/README.md` for setup, native invocation, evidence
contracts and hardware verification. `config.json` intentionally selects the
fixture backend. It never selects attached hardware by default.

`request.example.json` is one bounded observation. `smoke-test.sh` requires an
explicit configuration, binding, request and fresh output directory. Resource
examples contain placeholders; actual resources remain local and gitignored.

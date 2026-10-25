# Local deployment acceptance

Sact includes `sact-hello`, a trivial loopback service using `sact-runtime`.
It emits a BLAKE3-pinned local binary artifact for Valled's development process
control. See [the Valle runbook](../../valle/docs/local-deployment.md) for
commands, current-code findings, lifecycle behavior, and scope limits.

From this Sact root, with the sibling Valle binaries built:

```sh
cargo build --locked -p sact-hello
python3 scripts/local-deployment-smoke.py \
  --valled ../valle/target/debug/valled \
  --vworker ../valle/target/debug/vworker \
  --hello target/debug/sact-hello \
  --report /tmp/local-deployment-acceptance.json
```

The check launches actual processes and uses actual loopback HTTP responses.
It stops its services on completion. The local path uses no credentials and
does not replace the production OCI/native-service descriptor path.

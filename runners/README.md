# Runner directories

One directory per service, mirroring exactly what Valled mounts in production:

| Local | Container |
| --- | --- |
| `./runners/<service>/config.json` | `/run/valle/config/service.json` |
| `./runners/<service>/resources/` | `/run/valle/resources/` |

Configuration is committed. Resources are not:

```gitignore
/runners/*/resources/*.json
!/runners/*/resources/*.example.json
```

A clean checkout therefore has only the `*.example.json` templates. Bootstrap a
development environment by copying each one to its real name:

```sh
for service in vwriter vreader; do
  for template in runners/"$service"/resources/*.example.json; do
    cp -n "$template" "${template%.example.json}.json"
  done
done
```

Then edit the copies with the credentials your local MinIO actually uses. The
loader skips `*.example.json`, so the template and the real file can sit side by
side.

A resource file must declare the `resource_id` that its filename claims —
`minio-primary.json` must contain `"resource_id": "minio-primary"` — so a mount
that lands in the wrong place cannot answer for a connection it was never meant
to serve.

See [`docs/native-service-contract.md`](../docs/native-service-contract.md) for
the full contract.

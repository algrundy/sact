import test from "node:test";
import assert from "node:assert/strict";
import { createServer, request as httpRequest } from "node:http";
import { mkdir, mkdtemp, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { spawn } from "node:child_process";
import { once } from "node:events";
import process from "node:process";
import { argumentsFrom, load } from "../shared/config.ts";

const runners = new URL("../../../runners/vhttp/", import.meta.url);
const stub = new URL("stub-service.ts", import.meta.url).pathname;
const token = "example-test-token-123456";
const template = JSON.parse(
  await readFile(new URL("config.json", runners), "utf8"),
);

function listen(server) {
  return new Promise((resolve) =>
    server.listen(0, "127.0.0.1", () => resolve(server.address().port))
  );
}

async function freePort() {
  const probe = createServer();
  const port = await listen(probe);
  await new Promise((resolve) => probe.close(resolve));
  return port;
}

async function fixture({ storeEndpoint, port = 8083, extra = {} } = {}) {
  const root = await mkdtemp(join(tmpdir(), "sact-node-runtime-"));
  const resources = join(root, "resources");
  await mkdir(resources);
  const config = structuredClone(template);
  config.runtime.listen_address = "127.0.0.1:" + port;
  config.runtime.shutdown_grace_seconds = 2;
  await writeFile(join(root, "config.json"), JSON.stringify(config));
  await writeFile(join(root, "auth-token"), token + "\n");
  const files = {
    "minio-primary.json": {
      schema_version: 1,
      resource_id: "minio-primary",
      kind: "minio",
      endpoint: storeEndpoint ?? "http://127.0.0.1:9",
      region: "us-east-1",
      access_key_id: "example",
      secret_access_key: "example-secret",
      allow_http: true,
    },
    "http-example.json": {
      schema_version: 1,
      resource_id: "http-example",
      kind: "http_target",
      base_url: "https://example.org",
    },
    "ignored.example.json": { not: "loaded" },
    ...extra,
  };
  for (const [name, value] of Object.entries(files)) {
    await writeFile(
      join(resources, name),
      typeof value === "string" ? value : JSON.stringify(value),
    );
  }
  return { root, config: join(root, "config.json"), resources };
}

function run(args, env = {}) {
  const child = spawn(process.execPath, [stub, ...args], {
    env: { ...process.env, ...env },
    stdio: ["ignore", "pipe", "pipe"],
  });
  let stdout = "";
  let stderr = "";
  child.stdout.on("data", (chunk) => stdout += chunk);
  child.stderr.on("data", (chunk) => stderr += chunk);
  const exited = once(child, "exit").then(([code, signal]) => ({
    code,
    signal,
    stdout,
    stderr,
  }));
  return { child, exited };
}

async function waitReady(base) {
  for (let i = 0; i < 100; i++) {
    try {
      if ((await fetch(base + "/health/ready")).status === 200) return;
    } catch {
      // not listening yet
    }
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  throw new Error("service did not become ready");
}

test("arguments default to mounted paths and reject unknown input", () => {
  assert.deepEqual(argumentsFrom([]), {
    action: "serve",
    config: "/run/valle/config/service.json",
    resources: "/run/valle/resources",
  });
  assert.deepEqual(
    argumentsFrom(["check-config", "--config", "a", "--resources", "b"]),
    { action: "check-config", config: "a", resources: "b" },
  );
  assert.throws(() => argumentsFrom(["run"]));
  assert.throws(() => argumentsFrom(["serve", "--config"]));
  assert.throws(() => argumentsFrom(["serve", "--token", "x"]));
});

test("configuration loading binds resources and rejects mismatches", async () => {
  const good = await fixture();
  const loaded = await load(good.config, good.resources, "vhttp", false);
  assert.deepEqual([...loaded.resources.keys()].sort(), [
    "http-example",
    "minio-primary",
  ]);
  await assert.rejects(load(good.config, good.resources, "vbrowser", true));

  const unused = await fixture({
    extra: {
      "spare.json": {
        schema_version: 1,
        resource_id: "spare",
        kind: "http_target",
        base_url: "https://example.net",
      },
    },
  });
  await assert.rejects(
    load(unused.config, unused.resources, "vhttp", false),
    /unused resource spare/,
  );
  const wrongKind = await fixture({
    extra: {
      "http-example.json": {
        schema_version: 1,
        resource_id: "http-example",
        kind: "minio",
        endpoint: "https://store.example",
        region: "us-east-1",
        access_key_id: "a",
        secret_access_key: "b",
      },
    },
  });
  await assert.rejects(
    load(wrongKind.config, wrongKind.resources, "vhttp", false),
    /wrong-kind/,
  );
  const stray = await fixture({ extra: { "notes.txt": "x" } });
  await assert.rejects(
    load(stray.config, stray.resources, "vhttp", false),
    /unexpected resource file/,
  );
  const mismatch = await fixture({
    extra: {
      "http-example.json": {
        schema_version: 1,
        resource_id: "other",
        kind: "http_target",
        base_url: "https://example.org",
      },
    },
  });
  await assert.rejects(
    load(mismatch.config, mismatch.resources, "vhttp", false),
    /identity mismatch/,
  );
});

test("check-config reports the loaded deployment without serving", async () => {
  const paths = await fixture();
  const { exited } = run([
    "check-config",
    "--config",
    paths.config,
    "--resources",
    paths.resources,
  ]);
  const result = await exited;
  assert.equal(result.code, 0, result.stderr);
  assert.deepEqual(JSON.parse(result.stdout), {
    schema_version: 1,
    service_id: "vhttp",
    deployment_id: template.deployment_id,
    binding_count: 1,
    resource_ids: ["http-example", "minio-primary"],
  });
});

test("serve requires authentication, bounds bodies, and drains on SIGTERM", async () => {
  const heads = [];
  const store = createServer((request, response) => {
    if (request.method === "HEAD") heads.push(request.url);
    response.writeHead(request.method === "HEAD" ? 200 : 404);
    response.end();
  });
  const storePort = await listen(store);
  const port = await freePort();
  const paths = await fixture({
    storeEndpoint: "http://127.0.0.1:" + storePort,
    port,
  });
  const { child, exited } = run(
    ["serve", "--config", paths.config, "--resources", paths.resources],
    { SACT_AUTH_TOKEN_FILE: join(paths.root, "auth-token") },
  );
  try {
    const base = "http://127.0.0.1:" + port;
    await waitReady(base);
    assert.deepEqual(heads, ["/valle-objects"]);
    assert.equal((await fetch(base + "/health/live")).status, 200);

    const identity = {
      "x-valle-principal-id": "principal",
      "x-valle-space-id": "space",
      "x-valle-deployment-id": template.deployment_id,
    };
    const rejected = [
      {},
      { ...identity },
      { ...identity, authorization: "Bearer wrong-token-0000000000" },
      { ...identity, authorization: "Bearer " + token + "x" },
      {
        ...identity,
        authorization: "Bearer " + token,
        "x-valle-deployment-id": "another",
      },
      {
        authorization: "Bearer " + token,
        "x-valle-deployment-id": template.deployment_id,
        "x-valle-space-id": "space",
      },
      {
        authorization: "Bearer " + token,
        "x-valle-deployment-id": template.deployment_id,
        "x-valle-principal-id": "principal",
      },
    ];
    for (const headers of rejected) {
      for (
        const [method, path] of [["GET", "/v1/info"], ["POST", "/v1/invoke"]]
      ) {
        const response = await fetch(base + path, {
          method,
          headers,
          ...(method === "POST" ? { body: "{}" } : {}),
        });
        assert.equal(response.status, 401, JSON.stringify(headers));
        const body = await response.json();
        assert.equal(body.code, "unauthenticated");
        assert.equal(response.headers.get("x-request-id"), body.request_id);
      }
    }

    const authorized = { ...identity, authorization: "Bearer " + token };
    const info = await fetch(base + "/v1/info", { headers: authorized });
    assert.equal(info.status, 200);
    assert.deepEqual(
      { ...(await info.json()) },
      {
        service_id: "vhttp",
        deployment_id: template.deployment_id,
        state: "ready",
        binding_count: 1,
        in_flight: 0,
      },
    );
    const missing = await fetch(base + "/v1/missing", { headers: authorized });
    assert.equal(missing.status, 404);

    // A streamed (chunked) body past the invocation limit gets a response
    // rather than a reset connection.
    const oversized = await new Promise((resolve, reject) => {
      const outgoing = httpRequest(base + "/v1/invoke", {
        method: "POST",
        headers: authorized,
      }, (response) => {
        let text = "";
        response.on("data", (chunk) => text += chunk);
        response.on("end", () => resolve({ status: response.statusCode, text }));
      });
      outgoing.on("error", reject);
      outgoing.write(Buffer.alloc(40_000, 32));
      outgoing.write(Buffer.alloc(40_000, 32));
      outgoing.end();
    });
    assert.equal(oversized.status, 400);
    assert.equal(JSON.parse(oversized.text).code, "result_too_large");

    const invalid = await fetch(base + "/v1/invoke", {
      method: "POST",
      headers: authorized,
      body: "not json",
    });
    assert.equal(invalid.status, 400);
    assert.equal((await invalid.json()).code, "invalid_request");

    child.kill("SIGTERM");
    const result = await exited;
    assert.equal(result.code, 0, result.stderr);
    assert.equal(result.signal, null);
    await assert.rejects(fetch(base + "/health/live"));
  } finally {
    child.kill("SIGKILL");
    store.close();
  }
});

test("serve refuses to start without a valid token or ready store", async () => {
  const store = createServer((_request, response) => {
    response.writeHead(503);
    response.end();
  });
  const storePort = await listen(store);
  try {
    const paths = await fixture({
      storeEndpoint: "http://127.0.0.1:" + storePort,
      port: await freePort(),
    });
    const args = [
      "serve",
      "--config",
      paths.config,
      "--resources",
      paths.resources,
    ];
    const shortToken = join(paths.root, "short-token");
    await writeFile(shortToken, "short");
    for (
      const [file, pattern] of [
        [shortToken, /mounted service token is invalid/],
        [join(paths.root, "absent"), /ENOENT/],
        [join(paths.root, "auth-token"), /object store is not ready/],
      ]
    ) {
      const result = await run(args, { SACT_AUTH_TOKEN_FILE: file }).exited;
      assert.notEqual(result.code, 0);
      assert.match(result.stderr, pattern);
    }
  } finally {
    store.close();
  }
});

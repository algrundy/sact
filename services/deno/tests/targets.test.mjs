import test from "node:test";
import assert from "node:assert/strict";
import { createServer } from "node:http";
import { readFile } from "node:fs/promises";
import { validateConfig } from "../shared/config.ts";
import { targetUrl, validateJob } from "../shared/common.ts";
import { performHttp } from "../http-target/main.ts";
import { probeStore, readInput, writeOutput } from "../shared/store.ts";
import { createHash } from "node:crypto";
import { Buffer } from "node:buffer";

const base = new URL("../../../", import.meta.url);
const config = JSON.parse(
  await readFile(new URL("runners/vhttp/config.json", base)),
);
const binding = validateConfig(config, "vhttp", false).bindings["http-example"];

test("the shipped HTTP binding validates and pins the target path", () => {
  const target = { base_url: "https://example.org" };
  const job = validateJob(
    {
      schema_version: 1,
      path: "/api/transactions",
      method: "GET",
    },
    binding,
    false,
  );
  assert.equal(targetUrl(target, job, binding).origin, "https://example.org");
  assert.throws(() =>
    validateJob(
      { schema_version: 1, path: "//169.254.169.254/" },
      binding,
      false,
    )
  );
  assert.throws(() =>
    validateJob({ schema_version: 1, path: "/admin" }, binding, false)
  );
  assert.throws(() =>
    validateJob(
      {
        schema_version: 1,
        path: "/api/transactions",
        method: "DELETE",
      },
      binding,
      false,
    )
  );
});

test("HTTP worker fetches a bounded response and rejects off-origin redirects", async () => {
  const server = createServer((request, response) => {
    if (request.url === "/api/redirect") {
      response.writeHead(302, {
        location: "http://169.254.169.254/latest/meta-data",
      });
      response.end();
      return;
    }
    response.writeHead(200, { "content-type": "application/json" });
    response.end('{"ok":true}');
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  try {
    const port = server.address().port;
    const target = { base_url: `http://127.0.0.1:${port}`, headers: {} };
    const capture = await performHttp(
      {
        schema_version: 1,
        path: "/api/data",
        method: "GET",
      },
      binding,
      target,
    );
    assert.equal(capture.status, 200);
    assert.deepEqual(JSON.parse(new TextDecoder().decode(capture.body)), {
      ok: true,
    });
    await assert.rejects(
      performHttp(
        {
          schema_version: 1,
          path: "/api/redirect",
          method: "GET",
        },
        binding,
        target,
      ),
      { code: "forbidden" },
    );
  } finally {
    server.close();
  }
});

test("the object adapter returns immutable references and verifies input bytes", async () => {
  const objects = new Map();
  const server = createServer(async (request, response) => {
    assert.match(
      request.headers.authorization,
      /^AWS4-HMAC-SHA256 Credential=/,
    );
    if (request.method === "HEAD") {
      response.writeHead(200);
      response.end();
      return;
    }
    if (request.method === "PUT") {
      const chunks = [];
      for await (const chunk of request) chunks.push(chunk);
      objects.set(request.url, Buffer.concat(chunks));
      response.writeHead(200);
      response.end();
      return;
    }
    const bytes = objects.get(request.url);
    response.writeHead(bytes ? 200 : 404);
    response.end(bytes);
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  try {
    const resource = {
      endpoint: `http://127.0.0.1:${server.address().port}`,
      region: "us-east-1",
      access_key_id: "example",
      secret_access_key: "example-secret",
    };
    await probeStore(resource, binding.bucket);
    const bytes = new TextEncoder().encode(JSON.stringify({
      schema_version: 1,
      path: "/api/data",
    }));
    const digest = createHash("sha256").update(bytes).digest("hex");
    const key = binding.input_prefix + "/" + digest;
    objects.set("/" + binding.bucket + "/" + key, bytes);
    const input = {
      store_id: binding.store_id,
      bucket: binding.bucket,
      object_key: key,
      digest: { algorithm: "sha256", hex: digest },
      size_bytes: bytes.length,
      media_type: "application/json",
    };
    assert.deepEqual(await readInput(resource, binding, input), bytes);
    const output = await writeOutput(resource, binding, bytes);
    assert.equal(output.digest.hex, digest);
    assert.deepEqual(
      objects.get("/" + binding.bucket + "/" + output.object_key),
      Buffer.from(bytes),
    );
    await assert.rejects(
      readInput(resource, binding, {
        ...input,
        digest: { ...input.digest, hex: "0".repeat(64) },
      }),
      { code: "invalid_request" },
    );
  } finally {
    server.close();
  }
});

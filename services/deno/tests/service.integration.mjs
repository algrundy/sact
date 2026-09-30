import test from "node:test";
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { createServer } from "node:http";
import { mkdir, mkdtemp, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { spawn } from "node:child_process";
import { Buffer } from "node:buffer";
import process from "node:process";

const binary = process.env.VHTTP_BIN;

test(
  "compiled HTTP service accepts a Vworker invocation and publishes a capture reference",
  { skip: !binary },
  async () => {
    const objects = new Map();
    const fake = createServer(async (request, response) => {
      if (request.url === "/api/data") {
        response.writeHead(200, { "content-type": "application/json" });
        response.end('{"transactions":[1,2]}');
        return;
      }
      if (request.method === "HEAD") {
        response.writeHead(200);
        response.end();
        return;
      }
      if (request.method === "GET") {
        const bytes = objects.get(request.url);
        response.writeHead(bytes ? 200 : 404);
        response.end(bytes);
        return;
      }
      if (request.method === "PUT") {
        const chunks = [];
        for await (const chunk of request) chunks.push(chunk);
        objects.set(request.url, Buffer.concat(chunks));
        response.writeHead(200);
        response.end();
      }
    });
    await new Promise((resolve) => fake.listen(0, "127.0.0.1", resolve));
    const root = await mkdtemp(join(tmpdir(), "sact-vhttp-"));
    const resources = join(root, "resources");
    await mkdir(resources);
    const servicePortProbe = createServer();
    await new Promise((resolve) =>
      servicePortProbe.listen(0, "127.0.0.1", resolve)
    );
    const servicePort = servicePortProbe.address().port;
    await new Promise((resolve) => servicePortProbe.close(resolve));
    const endpoint = `http://127.0.0.1:${fake.address().port}`;
    const template = JSON.parse(
      await readFile(
        new URL(
          "../../../runners/vhttp/config.json",
          import.meta.url,
        ),
      ),
    );
    template.runtime.listen_address = `127.0.0.1:${servicePort}`;
    await writeFile(join(root, "config.json"), JSON.stringify(template));
    await writeFile(join(root, "auth-token"), "example-test-token-123456");
    await writeFile(
      join(resources, "minio-primary.json"),
      JSON.stringify({
        schema_version: 1,
        resource_id: "minio-primary",
        kind: "minio",
        endpoint,
        region: "us-east-1",
        access_key_id: "example",
        secret_access_key: "example-secret",
        allow_http: true,
      }),
    );
    await writeFile(
      join(resources, "http-example.json"),
      JSON.stringify({
        schema_version: 1,
        resource_id: "http-example",
        kind: "http_target",
        base_url: endpoint,
        headers: {},
        allow_http: true,
      }),
    );

    const job = Buffer.from(
      JSON.stringify({ schema_version: 1, path: "/api/data" }),
    );
    const digest = createHash("sha256").update(job).digest("hex");
    const objectKey = `targets/jobs/${digest}`;
    objects.set(`/valle-objects/${objectKey}`, job);
    const child = spawn(binary, [
      "serve",
      "--config",
      join(root, "config.json"),
      "--resources",
      resources,
    ], {
      env: { ...process.env, SACT_AUTH_TOKEN_FILE: join(root, "auth-token") },
      stdio: ["ignore", "pipe", "pipe"],
    });
    let stderr = "";
    child.stderr.setEncoding("utf8");
    child.stderr.on("data", (chunk) => stderr += chunk);
    try {
      let ready = false;
      for (let attempt = 0; attempt < 100; attempt++) {
        await new Promise((resolve) => setTimeout(resolve, 50));
        if (child.exitCode !== null) {
          throw new Error("service exited: " + stderr);
        }
        try {
          const response = await fetch(
            `http://127.0.0.1:${servicePort}/health/ready`,
          );
          if (response.ok) {
            ready = true;
            break;
          }
        } catch { /* listener is starting */ }
      }
      assert.ok(ready, "service did not become ready: " + stderr);
      const response = await fetch(
        `http://127.0.0.1:${servicePort}/v1/invoke`,
        {
          method: "POST",
          headers: {
            authorization: "Bearer example-test-token-123456",
            "content-type": "application/json",
            "x-valle-principal-id": "test-principal",
            "x-valle-space-id": "test-space",
            "x-valle-deployment-id": template.deployment_id,
          },
          body: JSON.stringify({
            schema_version: 1,
            job_id: "test-job",
            idempotency_key: "test-job",
            execution: {
              execution_id: "execution-1",
              trace_id: "trace-1",
              scope: { visibility: "public" },
              deadline_unix_ms: null,
            },
            binding_id: "http-example",
            inputs: [{
              contract: "target-job-v1",
              object: {
                store_id: "primary",
                bucket: "valle-objects",
                object_key: objectKey,
                digest: { algorithm: "sha256", hex: digest },
                size_bytes: job.length,
                media_type: "application/json",
              },
            }],
          }),
        },
      );
      const result = await response.json();
      assert.equal(response.status, 200, JSON.stringify(result));
      assert.equal(result.outputs[0].contract, "target-capture-v1");
      const output = result.outputs[0].object;
      const stored = objects.get("/" + output.bucket + "/" + output.object_key);
      assert.ok(stored, "capture was not stored");
      assert.equal(
        createHash("sha256").update(stored).digest("hex"),
        output.digest.hex,
      );
      const capture = JSON.parse(stored.toString());
      assert.deepEqual(
        JSON.parse(Buffer.from(capture.body_base64, "base64").toString()),
        {
          transactions: [1, 2],
        },
      );
    } finally {
      if (child.exitCode === null) {
        child.kill("SIGTERM");
        await new Promise((resolve) => child.once("exit", resolve));
      }
      await new Promise((resolve) => fake.close(resolve));
    }
  },
);

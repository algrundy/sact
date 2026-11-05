import test from "node:test";
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { createServer, request as httpRequest } from "node:http";
import { mkdir, mkdtemp, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { spawn } from "node:child_process";
import { once } from "node:events";
import process from "node:process";
import { blake3 } from "@noble/hashes/blake3.js";
import { validateConfig } from "../shared/config.ts";

const entry = new URL("../http-target/main.ts", import.meta.url).pathname;
const token = "example-test-token-123456";
// Resolvable only by the test proxy, so a successful fetch proves proxy use.
const targetHost = "vhttp-target.test";
const template = JSON.parse(
  await readFile(
    new URL("../../../runners/vhttp/config.json", import.meta.url),
    "utf8",
  ),
);

function listen(server) {
  return new Promise((resolve) =>
    server.listen(0, "127.0.0.1", () => resolve(server.address().port))
  );
}

function sha(bytes) {
  return createHash("sha256").update(bytes).digest("hex");
}

const pdf = Buffer.concat([
  Buffer.from("%PDF-1.4\n%\xe2\xe3\xcf\xd3\n", "latin1"),
  Buffer.from([0x00, 0xff, 0x80]),
  Buffer.from("\n1 0 obj\n<< /Type /Catalog >>\nendobj\ntrailer\n%%EOF\n"),
]);

async function world(t, configure = () => {}) {
  const hits = [];
  const target = createServer(async (request, response) => {
    hits.push(request.method + " " + request.url);
    if (request.url === "/api/data") {
      response.writeHead(200, { "content-type": "application/json" });
      response.end('{"transactions":[1,2]}');
    } else if (request.url === "/api/echo") {
      const chunks = [];
      for (const chunk of await request.toArray()) chunks.push(chunk);
      response.writeHead(200, { "content-type": "application/json" });
      response.end(Buffer.concat(chunks));
    } else if (request.url === "/api/hop") {
      response.writeHead(302, { location: "/api/data" });
      response.end();
    } else if (request.url === "/api/away") {
      response.writeHead(302, {
        location: "http://169.254.169.254/latest/meta-data",
      });
      response.end();
    } else if (request.url === "/api/big") {
      response.writeHead(200, { "content-type": "application/octet-stream" });
      response.end(Buffer.alloc(8192, 0x61));
    } else if (request.url === "/api/report.pdf") {
      response.writeHead(200, { "content-type": "application/pdf" });
      response.end(pdf);
    } else if (request.url === "/api/page.html") {
      response.writeHead(200, { "content-type": "application/pdf" });
      response.end("<!doctype html><title>login</title>");
    } else if (request.url === "/api/slow") {
      await new Promise((resolve) => setTimeout(resolve, 1000));
      response.writeHead(200, { "content-type": "text/plain" });
      response.end("slow");
    } else {
      response.writeHead(404);
      response.end();
    }
  });
  const targetPort = await listen(target);

  const proxied = [];
  const proxy = createServer((request, response) => {
    proxied.push(request.method + " " + request.url);
    const url = new URL(request.url);
    if (url.hostname !== targetHost) {
      response.writeHead(502);
      response.end();
      return;
    }
    const upstream = httpRequest({
      host: "127.0.0.1",
      port: targetPort,
      method: request.method,
      path: url.pathname + url.search,
      headers: request.headers,
    }, (reply) => {
      response.writeHead(reply.statusCode, reply.headers);
      reply.pipe(response);
    });
    request.pipe(upstream);
  });
  const proxyPort = await listen(proxy);

  const objects = new Map();
  const store = createServer(async (request, response) => {
    if (request.method === "HEAD") {
      response.writeHead(200);
      response.end();
    } else if (request.method === "PUT") {
      const body = Buffer.concat(await request.toArray());
      if (request.headers["if-none-match"] === "*" && objects.has(request.url)) {
        response.writeHead(412);
        response.end();
        return;
      }
      objects.set(request.url, body);
      response.writeHead(200);
      response.end();
    } else {
      const bytes = objects.get(request.url);
      response.writeHead(bytes ? 200 : 404);
      response.end(bytes);
    }
  });
  const storePort = await listen(store);

  const root = await mkdtemp(join(tmpdir(), "sact-vhttp-node-"));
  const resources = join(root, "resources");
  await mkdir(resources);
  const probe = createServer();
  const port = await listen(probe);
  await new Promise((resolve) => probe.close(resolve));
  const config = structuredClone(template);
  config.runtime.listen_address = "127.0.0.1:" + port;
  config.runtime.shutdown_grace_seconds = 5;
  config.bindings["http-example"].maximum_output_bytes = 4096;
  config.bindings["http-example"].maximum_input_bytes = 512;
  configure(config.bindings["http-example"]);
  await writeFile(join(root, "config.json"), JSON.stringify(config));
  await writeFile(join(root, "auth-token"), token);
  await writeFile(
    join(resources, "minio-primary.json"),
    JSON.stringify({
      schema_version: 1,
      resource_id: "minio-primary",
      kind: "minio",
      endpoint: "http://127.0.0.1:" + storePort,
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
      base_url: "http://" + targetHost,
      headers: { "x-target-key": "sealed-value" },
      proxy_url: "http://127.0.0.1:" + proxyPort,
      allow_http: true,
    }),
  );

  const child = spawn(process.execPath, [
    entry,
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
  child.stderr.on("data", (chunk) => stderr += chunk);
  const exited = once(child, "exit");
  t.after(async () => {
    child.kill("SIGKILL");
    for (const server of [target, proxy, store]) server.close();
  });

  const base = "http://127.0.0.1:" + port;
  for (let attempt = 0; attempt < 100; attempt++) {
    if (child.exitCode !== null) throw new Error("service exited: " + stderr);
    try {
      if ((await fetch(base + "/health/ready")).ok) break;
    } catch { /* listener is starting */ }
    await new Promise((resolve) => setTimeout(resolve, 50));
  }

  const headers = {
    authorization: "Bearer " + token,
    "content-type": "application/json",
    "x-valle-principal-id": "test-principal",
    "x-valle-space-id": "test-space",
    "x-valle-deployment-id": template.deployment_id,
  };
  async function invoke(job, idempotencyKey, extraHeaders = {}) {
    const bytes = Buffer.from(JSON.stringify(job));
    const digest = sha(bytes);
    const objectKey = "targets/jobs/" + digest;
    objects.set("/valle-objects/" + objectKey, bytes);
    const response = await fetch(base + "/v1/invoke", {
      method: "POST",
      headers: { ...headers, ...extraHeaders },
      body: JSON.stringify({
        schema_version: 1,
        job_id: "job-" + idempotencyKey,
        idempotency_key: idempotencyKey,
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
            size_bytes: bytes.length,
            media_type: "application/json",
          },
        }],
      }),
    });
    return { status: response.status, body: await response.json() };
  }
  function stored(object) {
    const bytes = objects.get("/" + object.bucket + "/" + object.object_key);
    assert.ok(bytes, "capture was not stored");
    assert.equal(sha(bytes), object.digest.hex);
    return JSON.parse(bytes.toString());
  }
  return {
    base,
    child,
    exited,
    hits,
    proxied,
    invoke,
    stored,
    headers,
    objects,
  };
}

test("HTTP service fetches through its proxy and replays the recorded capture", async (t) => {
  const w = await world(t);

  const unauthenticated = await w.invoke(
    { schema_version: 1, path: "/api/data" },
    "anon",
    { authorization: "Bearer not-the-mounted-token" },
  );
  assert.equal(unauthenticated.status, 401);
  assert.deepEqual(w.hits, []);

  const first = await w.invoke({ schema_version: 1, path: "/api/data" }, "k1");
  assert.equal(first.status, 200, JSON.stringify(first.body));
  assert.equal(first.body.outputs[0].contract, "target-capture-v1");
  const object = first.body.outputs[0].object;
  const capture = w.stored(object);
  assert.equal(capture.status, 200);
  assert.equal(capture.final_url, "http://" + targetHost + "/api/data");
  assert.deepEqual(
    JSON.parse(Buffer.from(capture.body_base64, "base64").toString()),
    { transactions: [1, 2] },
  );
  assert.deepEqual(w.proxied, ["GET http://" + targetHost + "/api/data"]);
  assert.deepEqual(w.hits, ["GET /api/data"]);

  // Same idempotency key and work: the recorded capture, with no new fetch.
  const replay = await w.invoke(
    { schema_version: 1, path: "/api/data" },
    "k1",
  );
  assert.equal(replay.status, 200);
  assert.deepEqual(replay.body, first.body);
  assert.deepEqual(w.hits, ["GET /api/data"]);

  // Same key, different work.
  const conflict = await w.invoke(
    { schema_version: 1, path: "/api/hop" },
    "k1",
  );
  assert.equal(conflict.status, 409);
  assert.equal(conflict.body.code, "idempotency_conflict");

  // A same-origin redirect is followed, still through the proxy.
  const hop = await w.invoke({ schema_version: 1, path: "/api/hop" }, "k2");
  assert.equal(hop.status, 200, JSON.stringify(hop.body));
  assert.ok(w.proxied.includes("GET http://" + targetHost + "/api/hop"));
  assert.equal(w.proxied.at(-1), "GET http://" + targetHost + "/api/data");

  const away = await w.invoke({ schema_version: 1, path: "/api/away" }, "k3");
  assert.equal(away.status, 403);
  assert.equal(away.body.code, "forbidden");
  assert.ok(!w.proxied.some((line) => line.includes("169.254.169.254")));

  const outside = await w.invoke({ schema_version: 1, path: "/admin" }, "k4");
  assert.equal(outside.status, 403);

  const big = await w.invoke({ schema_version: 1, path: "/api/big" }, "k5");
  assert.equal(big.status, 400);
  assert.equal(big.body.code, "result_too_large");

  const post = await w.invoke({
    schema_version: 1,
    path: "/api/echo",
    method: "POST",
    body_json: { query: "x" },
  }, "k6");
  assert.equal(post.status, 200, JSON.stringify(post.body));
  const echoed = w.stored(post.body.outputs[0].object);
  assert.deepEqual(
    JSON.parse(Buffer.from(echoed.body_base64, "base64").toString()),
    { query: "x" },
  );

  const oversizedJob = await w.invoke({
    schema_version: 1,
    path: "/api/echo",
    method: "POST",
    body_json: { query: "x".repeat(600) },
  }, "k7");
  assert.equal(oversizedJob.status, 403);
});

test("HTTP service drains an in-flight capture on SIGTERM", async (t) => {
  const w = await world(t);
  const pending = w.invoke({ schema_version: 1, path: "/api/slow" }, "slow");
  while (!w.hits.includes("GET /api/slow")) {
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  w.child.kill("SIGTERM");
  await new Promise((resolve) => setTimeout(resolve, 100));
  const ready = await fetch(w.base + "/health/ready").catch(() => null);
  assert.ok(!ready || ready.status === 503);
  const result = await pending;
  assert.equal(result.status, 200, JSON.stringify(result.body));
  const capture = w.stored(result.body.outputs[0].object);
  assert.equal(Buffer.from(capture.body_base64, "base64").toString(), "slow");
  const [code, signal] = await w.exited;
  assert.equal(code, 0);
  assert.equal(signal, null);
});

const documentPdf = {
  output_contract: "document.pdf",
  output_prefix: "sources",
  maximum_document_bytes: 2048,
};

test("a document binding publishes the verified PDF beside its capture", async (t) => {
  const w = await world(t, (binding) => {
    binding.document_pdf = documentPdf;
  });
  const first = await w.invoke(
    { schema_version: 1, path: "/api/report.pdf" },
    "pdf-1",
  );
  assert.equal(first.status, 200, JSON.stringify(first.body));
  const [captureOutput, pdfOutput] = first.body.outputs;
  assert.equal(captureOutput.contract, "target-capture-v1");
  assert.equal(pdfOutput.contract, "document.pdf");
  assert.equal(pdfOutput.emitted_records, 1);
  const hex = Buffer.from(blake3(pdf)).toString("hex");
  assert.deepEqual(pdfOutput.object, {
    store_id: "primary",
    bucket: "valle-objects",
    object_key: "sources/blake3/" + hex + ".pdf",
    digest: { algorithm: "blake3", hex },
    size_bytes: pdf.length,
    media_type: "application/pdf",
  });
  const pdfKey = "/valle-objects/" + pdfOutput.object.object_key;
  assert.deepEqual(w.objects.get(pdfKey), pdf);
  const capture = w.stored(captureOutput.object);
  assert.deepEqual(Buffer.from(capture.body_base64, "base64"), pdf);
  assert.equal(capture.final_url, "http://" + targetHost + "/api/report.pdf");
  assert.equal(capture.content_type, "application/pdf");

  // A retry returns the complete recorded output set without a fetch.
  const replay = await w.invoke(
    { schema_version: 1, path: "/api/report.pdf" },
    "pdf-1",
  );
  assert.deepEqual(replay.body, first.body);
  assert.equal(w.hits.filter((hit) => hit.endsWith(".pdf")).length, 1);

  // A crash after the objects but before the receipt: the retry fetches
  // again and reconciles the existing identical PDF object.
  const receipts = [...w.objects.keys()].filter((key) =>
    key.includes("/commits/")
  );
  assert.equal(receipts.length, 1);
  w.objects.delete(receipts[0]);
  const recovered = await w.invoke(
    { schema_version: 1, path: "/api/report.pdf" },
    "pdf-1",
  );
  assert.equal(recovered.status, 200, JSON.stringify(recovered.body));
  assert.deepEqual(recovered.body.outputs[1], pdfOutput);
  assert.equal(w.hits.filter((hit) => hit.endsWith(".pdf")).length, 2);

  // A recorded PDF that no longer verifies is not reported as committed.
  w.objects.delete(pdfKey);
  const missing = await w.invoke(
    { schema_version: 1, path: "/api/report.pdf" },
    "pdf-1",
  );
  assert.equal(missing.status, 503);
  assert.equal(missing.body.code, "commit_unknown");

  // Different bytes already at the PDF's content address are refused.
  w.objects.set(pdfKey, Buffer.from("not the pdf"));
  const tampered = await w.invoke(
    { schema_version: 1, path: "/api/report.pdf" },
    "pdf-2",
  );
  assert.equal(tampered.status, 503);
  assert.equal(tampered.body.code, "commit_unknown");
});

test("a document binding writes nothing for a capture that is not a PDF", async (t) => {
  const w = await world(t, (binding) => {
    binding.document_pdf = documentPdf;
  });
  const before = new Set(w.objects.keys());
  for (
    const [path, code] of [
      ["/api/missing.pdf", "capture_unsuccessful"],
      ["/api/page.html", "document_not_pdf"],
    ]
  ) {
    const result = await w.invoke({ schema_version: 1, path }, "bad-" + code);
    assert.equal(result.status, 422, JSON.stringify(result.body));
    assert.equal(result.body.code, code);
  }
  const written = [...w.objects.keys()].filter((key) =>
    !before.has(key) && !key.includes("/targets/jobs/")
  );
  assert.deepEqual(written, []);

  const capture = await w.invoke({ schema_version: 1, path: "/api/data" }, "x");
  assert.equal(capture.status, 422);
});

test("document bindings are explicit, HTTP-only and separately scoped", () => {
  const configured = (change, browser = false) => {
    const config = structuredClone(template);
    config.service_id = browser ? "vbrowser" : "vhttp";
    const binding = config.bindings["http-example"];
    if (browser) binding.methods = ["GET"];
    binding.document_pdf = { ...documentPdf, ...change };
    return () => validateConfig(config, config.service_id, browser);
  };
  assert.doesNotThrow(configured({}));
  assert.throws(configured({}, true), /browser binding cannot publish/);
  assert.throws(configured({ output_prefix: "targets/captures" }), /overlaps/);
  assert.throws(configured({ output_prefix: "targets" }), /overlaps/);
  assert.throws(configured({ output_contract: "target-capture-v1" }), /differ/);
  assert.throws(configured({ maximum_document_bytes: 2097153 }));
  assert.throws(configured({ extra: true }), /unknown field/);
});

test("a BLAKE3-addressed job, as Valle ingress writes it, is accepted and verified", async (t) => {
  const w = await world(t);
  const job = Buffer.from(JSON.stringify({ schema_version: 1, path: "/api/data" }));
  const hex = Buffer.from(blake3(job)).toString("hex");
  const key = "targets/jobs/blake3/" + hex + ".json";
  w.objects.set("/valle-objects/" + key, job);
  const send = (digestHex) =>
    fetch(w.base + "/v1/invoke", {
      method: "POST",
      headers: w.headers,
      body: JSON.stringify({
        schema_version: 1,
        job_id: "blake3-job",
        idempotency_key: "blake3-" + digestHex.slice(0, 8),
        execution: { execution_id: "e", trace_id: "t", scope: { visibility: "public" } },
        binding_id: "http-example",
        inputs: [{
          contract: "target-job-v1",
          object: {
            store_id: "primary",
            bucket: "valle-objects",
            object_key: key,
            digest: { algorithm: "blake3", hex: digestHex },
            size_bytes: job.length,
            media_type: "application/json",
          },
        }],
      }),
    });
  const accepted = await send(hex);
  assert.equal(accepted.status, 200, await accepted.clone().text());
  const wrong = await send("0".repeat(64));
  assert.equal(wrong.status, 400);
  assert.equal((await wrong.json()).code, "invalid_request");
});

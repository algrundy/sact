import test from "node:test";
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { captureToPdf } from "../http-target/document.ts";
import { captureDocument } from "../shared/server.ts";

const limits = {
  maximum_capture_bytes: 64 * 1024,
  maximum_document_bytes: 16 * 1024,
};
// Includes bytes that are not valid UTF-8 so exact preservation is tested.
const pdf = Buffer.concat([
  Buffer.from("%PDF-1.7\n%\xe2\xe3\xcf\xd3\n", "latin1"),
  Buffer.from([0x00, 0xff, 0x80, 0x9f, 0x0a]),
  Buffer.from("1 0 obj\n<< /Type /Catalog >>\nendobj\ntrailer\n%%EOF\n"),
]);

async function capture(body, overrides = {}) {
  const bytes = await captureDocument({
    status: 200,
    final_url: "https://example.org/files/report.pdf",
    content_type: "application/pdf",
    body: new Uint8Array(body),
    ...overrides,
  }, "job-1");
  return JSON.parse(new TextDecoder().decode(bytes));
}

const encode = (document) =>
  new TextEncoder().encode(JSON.stringify(document));

async function rejectsWith(document, code, status = 422) {
  await assert.rejects(
    captureToPdf(document instanceof Uint8Array ? document : encode(document), limits),
    (error) => {
      assert.equal(error.code, code);
      assert.equal(error.status, status);
      assert.equal(error.retryable, false);
      return true;
    },
  );
}

test("a successful PDF capture yields its exact bytes and metadata", async () => {
  const document = await capture(pdf);
  const verified = await captureToPdf(encode(document), limits);
  assert.equal(verified.media_type, "application/pdf");
  assert.deepEqual(Buffer.from(verified.bytes), pdf);
  const { body_base64: _, ...metadata } = document;
  assert.deepEqual(verified.capture, metadata);
  assert.equal(
    verified.capture.body_sha256,
    createHash("sha256").update(pdf).digest("hex"),
  );

  for (
    const content_type of [
      "application/pdf; charset=binary",
      "Application/PDF",
      "application/octet-stream",
    ]
  ) {
    const relabeled = await capture(pdf, { content_type });
    const result = await captureToPdf(encode(relabeled), limits);
    assert.equal(result.capture.content_type, content_type);
    assert.deepEqual(Buffer.from(result.bytes), pdf);
  }
});

test("failed or partial HTTP responses are refused", async () => {
  for (const status of [404, 500, 204, 206, 301]) {
    await rejectsWith(await capture(pdf, { status }), "capture_unsuccessful");
  }
});

test("content that is not a complete PDF is refused", async () => {
  const html = Buffer.from("<!doctype html><title>Not found</title>");
  await rejectsWith(await capture(html), "document_not_pdf");
  await rejectsWith(
    await capture(pdf, { content_type: "text/html" }),
    "document_not_pdf",
  );
  await rejectsWith(
    await capture(pdf.subarray(0, pdf.length - 7)),
    "document_not_pdf",
  );
  await rejectsWith(
    await capture(Buffer.from(" %PDF-1.7\n%%EOF\n")),
    "document_not_pdf",
  );
  await rejectsWith(await capture(Buffer.alloc(0)), "result_too_large", 400);
});

test("oversized captures and documents are refused before use", async () => {
  const large = Buffer.concat([
    Buffer.from("%PDF-1.4\n"),
    Buffer.alloc(limits.maximum_document_bytes, 0x20),
    Buffer.from("%%EOF\n"),
  ]);
  const document = await capture(large);
  await rejectsWith(document, "result_too_large", 400);
  await assert.rejects(
    captureToPdf(encode(await capture(pdf)), {
      ...limits,
      maximum_capture_bytes: 64,
    }),
    { code: "result_too_large", status: 400 },
  );
});

test("a body that does not match its recorded digest is refused", async () => {
  const document = await capture(pdf);
  await rejectsWith(
    { ...document, body_sha256: "0".repeat(64) },
    "digest_mismatch",
  );
  const altered = Buffer.from(pdf);
  altered[20] ^= 1;
  await rejectsWith(
    { ...document, body_base64: altered.toString("base64") },
    "digest_mismatch",
  );
});

test("malformed capture documents are refused", async () => {
  const document = await capture(pdf);
  await rejectsWith({ ...document, extra: true }, "invalid_capture");
  await rejectsWith({ ...document, schema_version: 2 }, "invalid_capture");
  await rejectsWith({ ...document, body_base64: "not base64!" }, "invalid_capture");
  await rejectsWith({ ...document, body_sha256: "ABC" }, "invalid_capture");
  await rejectsWith({ ...document, final_url: "file:///etc/passwd" }, "invalid_capture");
  const { body_base64: _, ...withoutBody } = document;
  await rejectsWith(withoutBody, "invalid_capture");
  await rejectsWith(new Uint8Array([0xff, 0xfe]), "invalid_capture");
});

import { realpathSync } from "node:fs";
import process from "node:process";
import { pathToFileURL } from "node:url";
import { blake3 } from "@noble/hashes/blake3.js";
import { fetch, ProxyAgent } from "undici";
import {
  type Binding,
  boundedBody,
  type Capture,
  type FetchJob,
  type Resource,
  ServiceFailure,
  targetUrl,
} from "../shared/common.ts";
import { type DerivedOutput, runService } from "../shared/server.ts";
import { lookupArchive, submitCapture, waitForArchive } from "./archive.ts";
import { captureToPdf } from "./document.ts";

// For a `document_pdf` binding, the capture body must be a verified PDF; it
// is then also published at a BLAKE3 content address for `document.pdf`
// consumers. Any failure rejects the whole invocation before a write.
export async function derivePdf(
  binding: Binding,
  capture: Uint8Array,
): Promise<DerivedOutput[]> {
  const document = binding.document_pdf;
  if (!document) return [];
  const verified = await captureToPdf(capture, {
    maximum_capture_bytes: binding.maximum_output_bytes,
    maximum_document_bytes: document.maximum_document_bytes,
  });
  const hex = Array.from(
    blake3(verified.bytes),
    (byte) => byte.toString(16).padStart(2, "0"),
  ).join("");
  return [{
    contract: document.output_contract,
    object: {
      store_id: binding.store_id,
      bucket: binding.bucket,
      object_key: document.output_prefix + "/blake3/" + hex + ".pdf",
      digest: { algorithm: "blake3", hex },
      size_bytes: verified.bytes.length,
      media_type: verified.media_type,
    },
    bytes: verified.bytes,
  }];
}

export async function performHttp(
  job: FetchJob,
  binding: Binding,
  target: Resource,
  signal?: AbortSignal,
): Promise<Capture> {
  const original = targetUrl(target, job, binding);
  const archived = binding.require_archive === true || Boolean(target.proxy_token);
  const requestTimeout = AbortSignal.timeout(binding.timeout_ms);
  const deadline = signal ? AbortSignal.any([signal, requestTimeout]) : requestTimeout;
  if (archived) {
    if ((job.method ?? "GET") !== "GET" || job.body_json !== undefined) {
      throw new ServiceFailure(400, "invalid_request", false, "archive acquisition requires GET");
    }
    const existing = await lookupArchive(target, job, binding, deadline);
    if (existing === "pending") return waitForArchive(target, job, binding, signal);
    if (existing !== "missing") return existing;
  }
  const origin = original.origin;
  let url = original;
  // Plain-HTTP targets are forwarded in absolute form and HTTPS targets are
  // tunneled with CONNECT, as Deno's proxy client did.
  const client = target.proxy_url
    ? new ProxyAgent({
      uri: target.proxy_url,
      proxyTunnel: false,
      ...(target.proxy_token ? { token: `Bearer ${target.proxy_token}` } : {}),
      ...(target.proxy_ca_pem ? { proxyTls: { ca: target.proxy_ca_pem } } : {}),
    })
    : undefined;
  const body = job.body_json === undefined
    ? undefined
    : JSON.stringify(job.body_json);
  if (
    body && new TextEncoder().encode(body).length > binding.maximum_input_bytes
  ) {
    throw new ServiceFailure(
      400,
      "invalid_request",
      false,
      "request body exceeds binding limit",
    );
  }
  try {
    for (let redirect = 0; redirect <= 3; redirect++) {
      let response: Awaited<ReturnType<typeof fetch>>;
      try {
        response = await fetch(url, {
          method: job.method ?? "GET",
          body,
          headers: {
            ...target.headers,
            ...(archived ? { "Accept-Encoding": "identity" } : {}),
            "User-Agent": binding.user_agent,
            ...(body ? { "Content-Type": "application/json" } : {}),
          },
          redirect: "manual",
          signal: deadline,
          ...(client ? { dispatcher: client } : {}),
        });
      } catch (error) {
        if (error instanceof DOMException && error.name === "TimeoutError") {
          throw new ServiceFailure(
            504,
            "operation_timeout",
            true,
            "target request timed out",
          );
        }
        throw new ServiceFailure(
          503,
          "backend_unavailable",
          true,
          "target request failed",
        );
      }
      if ([301, 302, 303, 307, 308].includes(response.status)) {
        await response.body?.cancel();
        if (redirect === 3) {
          throw new ServiceFailure(
            400,
            "invalid_request",
            false,
            "target redirected too many times",
          );
        }
        const location = response.headers.get("location");
        if (!location) {
          throw new ServiceFailure(
            400,
            "invalid_request",
            false,
            "target redirect has no location",
          );
        }
        const next = new URL(location, url);
        if (next.origin !== origin) {
          throw new ServiceFailure(
            403,
            "forbidden",
            false,
            "target redirected outside its origin",
          );
        }
        // 301/302/303 may change POST semantics; refuse the ambiguity.
        if (body && response.status !== 307 && response.status !== 308) {
          throw new ServiceFailure(
            400,
            "invalid_request",
            false,
            "POST redirect is unsupported",
          );
        }
        url = targetUrl(target, {
          ...job,
          path: next.pathname,
          query: Object.fromEntries(next.searchParams),
        }, binding);
        continue;
      }
      if (response.status === 429 || response.status >= 500) {
        throw new ServiceFailure(
          503,
          "backend_unavailable",
          true,
          "target is temporarily unavailable",
        );
      }
      const encoding = response.headers.get("content-encoding");
      if (archived && encoding && encoding.toLowerCase() !== "identity") {
        await response.body?.cancel();
        throw new ServiceFailure(422, "archive_rejected", false, "origin returned encoded archive payload");
      }
      const bytes = await boundedBody(
        response as unknown as Response,
        binding.maximum_output_bytes,
        deadline,
      );
      const capture: Capture = {
        status: response.status,
        final_url: response.url,
        content_type: response.headers.get("content-type") ??
          "application/octet-stream",
        body: bytes,
        response_headers: [...response.headers.entries()],
      };
      if (!archived) return capture;
      const staged = await submitCapture(target, job, capture, original, deadline);
      const committed = await waitForArchive(target, job, binding, signal);
      if (committed.archive?.capture_id !== staged.capture_id ||
        committed.archive.sha256 !== staged.sha256) {
        throw new ServiceFailure(503, "backend_unavailable", true, "archive receipt does not match acquisition");
      }
      committed.archive.replayed = false;
      return committed;
    }
    throw new ServiceFailure(
      500,
      "internal_error",
      false,
      "redirect loop failed",
    );
  } finally {
    await client?.destroy();
  }
}

if (
  process.argv[1] &&
  pathToFileURL(realpathSync(process.argv[1])).href === import.meta.url
) await runService("vhttp", false, performHttp, derivePdf);

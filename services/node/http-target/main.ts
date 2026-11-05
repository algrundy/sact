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
  const origin = original.origin;
  let url = original;
  // Plain-HTTP targets are forwarded in absolute form and HTTPS targets are
  // tunneled with CONNECT, as Deno's proxy client did.
  const client = target.proxy_url
    ? new ProxyAgent({ uri: target.proxy_url, proxyTunnel: false })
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
            "User-Agent": binding.user_agent,
            ...(body ? { "Content-Type": "application/json" } : {}),
          },
          redirect: "manual",
          signal: signal
            ? AbortSignal.any([signal, AbortSignal.timeout(binding.timeout_ms)])
            : AbortSignal.timeout(binding.timeout_ms),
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
      const bytes = await boundedBody(
        response as unknown as Response,
        binding.maximum_output_bytes,
        signal,
      );
      return {
        status: response.status,
        final_url: response.url,
        content_type: response.headers.get("content-type") ??
          "application/octet-stream",
        body: bytes,
      };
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

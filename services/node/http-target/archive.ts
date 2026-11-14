// Capture handoff to Vproxy's runner listener (`POST /v1/captures`).
//
// The runner already holds the exact response bytes it selected. It sends
// them with their provenance; Vproxy re-checks the URLs against the same
// target policy it enforces for tunnels, stages the bytes, verifies the
// SHA-256, commits the create-only manifest and publishes the CaptureRef
// that Vnet archives as a WARC record.
import { createHash } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { Agent, fetch } from "undici";
import {
  type ArchiveReceipt,
  type Binding,
  boundedBody,
  type Capture,
  type FetchJob,
  type Resource,
  ServiceFailure,
} from "../shared/common.ts";

export const CAPTURES_PATH = "/v1/captures";
export const PROVENANCE_HEADER = "valle-capture-provenance";

export async function submitCapture(
  target: Resource,
  job: FetchJob,
  capture: Capture,
  requested: URL,
  signal?: AbortSignal,
): Promise<{ capture_id: string; sha256: string }> {
  if (!target.proxy_url || !target.proxy_token || !job.observation_key) {
    throw new ServiceFailure(500, "internal_error", false, "archive is not configured");
  }
  const sha256 = createHash("sha256").update(capture.body).digest("hex");
  const provenance = {
    schema_version: 1,
    observation_key: job.observation_key,
    job_path: job.path,
    requested_url: requested.toString(),
    effective_url: capture.final_url,
    status: capture.status,
    response_headers: capture.response_headers ?? [
      ["content-type", capture.content_type],
    ],
    fetched_at: new Date().toISOString(),
    sha256,
  };
  const dispatcher = new Agent({
    connect: target.proxy_ca_pem ? { ca: target.proxy_ca_pem } : {},
  });
  try {
    const endpoint = new URL(CAPTURES_PATH, new URL(target.proxy_url).origin);
    let response: Awaited<ReturnType<typeof fetch>>;
    try {
      response = await fetch(endpoint, {
        method: "POST",
        headers: {
          authorization: `Bearer ${target.proxy_token}`,
          [PROVENANCE_HEADER]: Buffer.from(JSON.stringify(provenance)).toString("base64"),
          "content-type": "application/octet-stream",
        },
        body: capture.body,
        dispatcher,
        signal,
      });
    } catch {
      throw new ServiceFailure(503, "backend_unavailable", true, "archive handoff failed");
    }
    const text = await response.text();
    if (response.status !== 200 && response.status !== 202) {
      const retryable = response.status === 503;
      throw new ServiceFailure(
        retryable ? 503 : 422,
        retryable ? "backend_unavailable" : "archive_rejected",
        retryable,
        `archive refused the capture (${response.status})`,
      );
    }
    const staged = JSON.parse(text) as { capture_id: string; body: { sha256: string } };
    if (!/^[a-f0-9]{64}$/.test(staged.capture_id) || staged.body?.sha256 !== sha256) {
      throw new ServiceFailure(503, "backend_unavailable", true, "archive digest mismatch");
    }
    return { capture_id: staged.capture_id, sha256 };
  } finally {
    await dispatcher.close();
  }
}


type ArchiveLookup = Capture | "missing" | "pending";

export async function lookupArchive(
  target: Resource,
  job: FetchJob,
  binding: Binding,
  signal?: AbortSignal,
): Promise<ArchiveLookup> {
  if (!target.proxy_url || !target.proxy_token || !job.observation_key) {
    throw new ServiceFailure(500, "internal_error", false, "archive is not configured");
  }
  const dispatcher = new Agent({
    connect: target.proxy_ca_pem ? { ca: target.proxy_ca_pem } : {},
  });
  try {
    const endpoint = new URL(CAPTURES_PATH, new URL(target.proxy_url).origin);
    const response = await fetch(endpoint, {
      headers: {
        authorization: `Bearer ${target.proxy_token}`,
        [PROVENANCE_HEADER]: Buffer.from(JSON.stringify({
          observation_key: job.observation_key,
          job_path: job.path,
        })).toString("base64"),
      },
      dispatcher,
      signal,
      redirect: "error",
    });
    if (response.status === 404) return "missing";
    if (response.status === 202) return "pending";
    if (!response.ok) {
      throw new ServiceFailure(503, "backend_unavailable", true, "archive status unavailable");
    }
    const meta = JSON.parse(Buffer.from(
      response.headers.get("valle-capture-receipt") ?? "", "base64",
    ).toString("utf8")) as {
      receipt: ArchiveReceipt; status: number; final_url: string;
      content_type: string | null; fetched_at: string;
    };
    const receipt = meta.receipt;
    if (receipt?.schema_version !== 1 || !/^[a-f0-9]{64}$/.test(receipt.capture_id) ||
      !receipt.index_key || !receipt.parquet?.key || !receipt.warc_record_id ||
      !Number.isFinite(Date.parse(meta.fetched_at))) {
      throw new ServiceFailure(503, "backend_unavailable", true, "invalid archive receipt");
    }
    const body = await boundedBody(response as unknown as Response, binding.maximum_output_bytes, signal);
    const sha256 = createHash("sha256").update(body).digest("hex");
    if (receipt.payload_bytes !== body.length || receipt.payload_sha256 !== sha256) {
      throw new ServiceFailure(503, "backend_unavailable", true, "archived PDF digest mismatch");
    }
    return {
      status: meta.status,
      final_url: meta.final_url,
      content_type: meta.content_type ?? "application/octet-stream",
      observed_at: meta.fetched_at,
      body,
      archive: { capture_id: receipt.capture_id, sha256, replayed: true, receipt },
    };
  } catch (error) {
    if (error instanceof ServiceFailure) throw error;
    throw new ServiceFailure(503, "backend_unavailable", true, "archive status unavailable");
  } finally {
    await dispatcher.destroy();
  }
}

export async function waitForArchive(
  target: Resource,
  job: FetchJob,
  binding: Binding,
  signal?: AbortSignal,
): Promise<Capture> {
  const timeout = AbortSignal.timeout(binding.timeout_ms);
  const deadline = signal ? AbortSignal.any([signal, timeout]) : timeout;
  try {
    while (!deadline.aborted) {
      const capture = await lookupArchive(target, job, binding, deadline);
      if (capture === "missing") break;
      if (capture !== "pending") return capture;
      await delay(250, undefined, { signal: deadline });
    }
  } catch (error) {
    if (!deadline.aborted) throw error;
  }
  throw new ServiceFailure(503, "archive_pending", true, "WARC archive has not committed");
}

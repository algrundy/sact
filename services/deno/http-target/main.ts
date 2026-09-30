import {
  type Binding,
  boundedBody,
  type Capture,
  type FetchJob,
  type Resource,
  ServiceFailure,
  targetUrl,
} from "../shared/common.ts";
import { runService } from "../shared/server.ts";

export async function performHttp(
  job: FetchJob,
  binding: Binding,
  target: Resource,
  signal?: AbortSignal,
): Promise<Capture> {
  const original = targetUrl(target, job, binding);
  const origin = original.origin;
  let url = original;
  const client = target.proxy_url
    ? Deno.createHttpClient({
      proxy: { url: target.proxy_url },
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
      let response: Response;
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
          ...(client ? { client } : {}),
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
        response,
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
    client?.close();
  }
}

if (import.meta.main) await runService("vhttp", false, performHttp);

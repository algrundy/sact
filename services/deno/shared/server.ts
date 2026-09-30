import {
  assertObject,
  type Binding,
  boundedBody,
  type Capture,
  exactKeys,
  type FetchJob,
  type Invocation,
  type Resource,
  safeEqual,
  ServiceFailure,
  sha256,
  token,
  validateJob,
} from "./common.ts";
import { argumentsFrom, load } from "./config.ts";
import { probeStore, readInput, writeOutput } from "./store.ts";

export type Performer = (
  job: FetchJob,
  binding: Binding,
  target: Resource,
  signal?: AbortSignal,
) => Promise<Capture>;

function encodeBase64(bytes: Uint8Array): string {
  let result = "";
  for (let offset = 0; offset < bytes.length; offset += 24_576) {
    const chunk = bytes.subarray(offset, offset + 24_576);
    result += btoa(String.fromCharCode(...chunk));
  }
  return result;
}

async function captureDocument(
  capture: Capture,
  jobId: string,
): Promise<Uint8Array> {
  return new TextEncoder().encode(JSON.stringify({
    schema_version: 1,
    job_id: jobId,
    observed_at: new Date().toISOString(),
    status: capture.status,
    final_url: capture.final_url,
    content_type: capture.content_type,
    body_sha256: await sha256(capture.body),
    body_base64: encodeBase64(capture.body),
  }));
}

function validateInvocation(value: unknown, binding: Binding): Invocation {
  try {
    const document = assertObject(value, "invocation");
    exactKeys(document, [
      "schema_version",
      "job_id",
      "idempotency_key",
      "execution",
      "binding_id",
      "inputs",
    ], "invocation");
    if (document.schema_version !== 1) {
      throw new ServiceFailure(
        400,
        "invalid_request",
        false,
        "unsupported invocation schema",
      );
    }
    token(document.job_id, "job_id");
    token(document.idempotency_key, "idempotency_key");
    assertObject(document.execution, "execution");
    if (!Array.isArray(document.inputs) || document.inputs.length !== 1) {
      throw new ServiceFailure(
        400,
        "invalid_request",
        false,
        "one input is required",
      );
    }
    const input = assertObject(document.inputs[0], "input");
    exactKeys(input, ["contract", "object"], "input");
    if (input.contract !== binding.input_contract) {
      throw new ServiceFailure(
        403,
        "forbidden",
        false,
        "input contract is not bound",
      );
    }
    assertObject(input.object, "input object");
    return document as unknown as Invocation;
  } catch (error) {
    if (error instanceof ServiceFailure) throw error;
    throw new ServiceFailure(
      400,
      "invalid_request",
      false,
      "invalid invocation",
    );
  }
}

function responseError(error: unknown, requestId: string): Response {
  const failure = error instanceof ServiceFailure
    ? error
    : new ServiceFailure(500, "internal_error", false, "target service failed");
  if (!(error instanceof ServiceFailure)) {
    console.error(
      "target service fault",
      requestId,
      error instanceof Error ? error.name : "unknown",
    );
  }
  return Response.json({
    request_id: requestId,
    code: failure.code,
    message: failure.message,
    retryable: failure.retryable,
  }, { status: failure.status, headers: { "x-request-id": requestId } });
}

function responseJson(
  value: unknown,
  requestId: string,
  status = 200,
): Response {
  return Response.json(value, {
    status,
    headers: { "x-request-id": requestId },
  });
}

export async function runService(
  serviceId: string,
  browser: boolean,
  perform: Performer,
): Promise<void> {
  const args = argumentsFrom(Deno.args);
  const { config, resources } = await load(
    args.config,
    args.resources,
    serviceId,
    browser,
  );
  if (args.action === "check-config") {
    console.log(JSON.stringify({
      schema_version: 1,
      service_id: config.service_id,
      deployment_id: config.deployment_id,
      binding_count: Object.keys(config.bindings).length,
      resource_ids: [...resources.keys()].sort(),
    }));
    return;
  }

  const authPath = Deno.env.get("SACT_AUTH_TOKEN_FILE") ??
    "/run/valle/service-runtime/auth-token";
  const secret = (await Deno.readTextFile(authPath)).replace(/\n$/, "");
  if (secret.length < 16 || secret.length > 4096 || !/^[!-~]+$/.test(secret)) {
    throw new Error("mounted service token is invalid");
  }

  let ready = false;
  let draining = false;
  let failures = 0;
  let inFlight = 0;
  const stores = [
    ...new Set(
      Object.values(config.bindings).map(
        (binding) => binding.store_connection_id + "|" + binding.bucket,
      ),
    ),
  ];
  const probe = async () => {
    try {
      for (const route of stores) {
        const [id, bucket] = route.split("|");
        await probeStore(resources.get(id)!, bucket);
      }
      failures = 0;
      if (!draining) ready = true;
    } catch {
      failures++;
      if (failures >= 3) ready = false;
    }
  };

  const [hostname, portText] = config.runtime.listen_address.split(":");
  const server = Deno.serve(
    { hostname, port: Number(portText) },
    async (request) => {
      const requestId = crypto.randomUUID();
      const path = new URL(request.url).pathname;
      if (request.method === "GET" && path === "/health/live") {
        return responseJson({ status: "live" }, requestId);
      }
      if (request.method === "GET" && path === "/health/ready") {
        return responseJson(
          { status: ready ? "ready" : "unready" },
          requestId,
          ready ? 200 : 503,
        );
      }
      if (
        !safeEqual(
          request.headers.get("authorization") ?? "",
          "Bearer " + secret,
        ) ||
        request.headers.get("x-valle-deployment-id") !== config.deployment_id ||
        !request.headers.get("x-valle-principal-id") ||
        !request.headers.get("x-valle-space-id")
      ) {
        return responseError(
          new ServiceFailure(
            401,
            "unauthenticated",
            false,
            "authentication is required",
          ),
          requestId,
        );
      }
      if (request.method === "GET" && path === "/v1/info") {
        return responseJson({
          service_id: config.service_id,
          deployment_id: config.deployment_id,
          state: draining ? "draining" : ready ? "ready" : "starting",
          binding_count: Object.keys(config.bindings).length,
          in_flight: inFlight,
        }, requestId);
      }
      if (request.method !== "POST" || path !== "/v1/invoke") {
        return responseError(
          new ServiceFailure(404, "not_found", false, "operation not found"),
          requestId,
        );
      }
      if (!ready || draining || inFlight >= config.runtime.maximum_in_flight) {
        return responseError(
          new ServiceFailure(
            503,
            "service_unavailable",
            true,
            "service is not accepting work",
          ),
          requestId,
        );
      }
      inFlight++;
      const controller = new AbortController();
      const deadline = setTimeout(
        () => controller.abort(),
        config.runtime.request_timeout_seconds * 1000,
      );
      try {
        const body = await boundedBody(
          request as unknown as Response,
          65_536,
          controller.signal,
        );
        let parsed: unknown;
        try {
          parsed = JSON.parse(new TextDecoder().decode(body));
        } catch {
          throw new ServiceFailure(
            400,
            "invalid_request",
            false,
            "invalid invocation JSON",
          );
        }
        let document: ReturnType<typeof assertObject>;
        let bindingId: string;
        try {
          document = assertObject(parsed, "invocation");
          bindingId = token(document.binding_id, "binding_id");
        } catch {
          throw new ServiceFailure(
            400,
            "invalid_request",
            false,
            "invalid invocation",
          );
        }
        const binding = config.bindings[bindingId];
        if (!binding) {
          throw new ServiceFailure(
            403,
            "forbidden",
            false,
            "binding is not installed",
          );
        }
        const invocation = validateInvocation(document, binding);
        const target = resources.get(binding.target_connection_id)!;
        const store = resources.get(binding.store_connection_id)!;
        const inputBytes = await readInput(
          store,
          binding,
          invocation.inputs[0].object,
          controller.signal,
        );
        let jobDocument: unknown;
        try {
          jobDocument = JSON.parse(new TextDecoder().decode(inputBytes));
        } catch {
          throw new ServiceFailure(
            400,
            "invalid_request",
            false,
            "invalid target job JSON",
          );
        }
        const job = validateJob(jobDocument, binding, browser);
        const capture = await perform(job, binding, target, controller.signal);
        const output = await captureDocument(capture, invocation.job_id);
        const object = await writeOutput(
          store,
          binding,
          output,
          controller.signal,
        );
        return responseJson({
          schema_version: 1,
          outputs: [{
            contract: binding.output_contract,
            object,
            emitted_records: 1,
          }],
        }, requestId);
      } catch (error) {
        if (controller.signal.aborted) {
          return responseError(
            new ServiceFailure(
              504,
              "operation_timeout",
              true,
              "target operation timed out",
            ),
            requestId,
          );
        }
        return responseError(error, requestId);
      } finally {
        clearTimeout(deadline);
        inFlight--;
      }
    },
  );

  await probe();
  if (!ready) {
    await server.shutdown();
    throw new Error("object store is not ready");
  }
  const timer = setInterval(probe, 10_000);
  const stop = async () => {
    if (draining) return;
    draining = true;
    ready = false;
    clearInterval(timer);
    const deadline = Date.now() + config.runtime.shutdown_grace_seconds * 1000;
    while (inFlight > 0 && Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 25));
    }
    await server.shutdown();
  };
  Deno.addSignalListener("SIGTERM", stop);
  Deno.addSignalListener("SIGINT", stop);
  await server.finished;
}

import {
  createServer,
  type IncomingMessage,
  type ServerResponse,
} from "node:http";
import { readFile } from "node:fs/promises";
import process from "node:process";
import {
  assertObject,
  type Binding,
  boundedBody,
  type Capture,
  exactKeys,
  type FetchJob,
  type Invocation,
  type ObjectRef,
  type Resource,
  safeEqual,
  ServiceFailure,
  sha256,
  token,
  validateJob,
} from "./common.ts";
import { argumentsFrom, load } from "./config.ts";
import {
  commitReceipt,
  lookupReceipt,
  type Output,
  probeStore,
  putImmutable,
  readInput,
  writeOutput,
} from "./store.ts";

type Handler = (request: Request) => Promise<Response>;

type Listener = { shutdown(): Promise<void>; finished: Promise<void> };

// Pull-based so that an abandoned body applies backpressure rather than
// destroying the socket before the error response is written.
function requestBody(message: IncomingMessage): ReadableStream<Uint8Array> {
  const chunks = message[Symbol.asyncIterator]();
  return new ReadableStream({
    async pull(controller) {
      const { done, value } = await chunks.next();
      if (done) controller.close();
      else controller.enqueue(new Uint8Array(value));
    },
  });
}

function toRequest(message: IncomingMessage): Request {
  const headers = new Headers();
  for (let i = 0; i < message.rawHeaders.length; i += 2) {
    headers.append(message.rawHeaders[i], message.rawHeaders[i + 1]);
  }
  const method = message.method ?? "GET";
  const target = message.url ?? "/";
  return new Request(
    target.startsWith("/") ? "http://service" + target : target,
    {
      method,
      headers,
      ...(method === "GET" || method === "HEAD"
        ? {}
        : { body: requestBody(message), duplex: "half" }),
    } as RequestInit,
  );
}

async function sendResponse(
  message: IncomingMessage,
  outgoing: ServerResponse,
  response: Response,
): Promise<void> {
  const body = new Uint8Array(await response.arrayBuffer());
  const headers: Record<string, string> = {};
  response.headers.forEach((value, key) => {
    headers[key] = value;
  });
  headers["content-length"] = String(body.length);
  // Unread request bytes cannot be reused on this connection.
  if (!message.complete) headers.connection = "close";
  outgoing.writeHead(response.status, headers);
  outgoing.end(body);
}

function serve(
  hostname: string,
  port: number,
  handler: Handler,
): Promise<Listener> {
  const server = createServer((message, outgoing) => {
    let request: Request;
    try {
      request = toRequest(message);
    } catch {
      outgoing.writeHead(400, { connection: "close" });
      outgoing.end();
      return;
    }
    handler(request).catch(() =>
      new Response("Internal Server Error", { status: 500 })
    ).then((response) => sendResponse(message, outgoing, response)).catch(
      () => outgoing.destroy(),
    );
  });
  const finished = new Promise<void>((resolve) =>
    server.once("close", () => resolve())
  );
  return new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(port, hostname, () => {
      server.off("error", reject);
      console.log("Listening on http://" + hostname + ":" + port + "/");
      resolve({
        shutdown: () =>
          new Promise<void>((done) => {
            server.close(() => done());
            server.closeIdleConnections();
          }),
        finished,
      });
    });
  });
}

// An additional output computed from the encoded capture. It is fully
// verified before anything is written, and stored create-only afterwards.
export type DerivedOutput = {
  contract: string;
  object: ObjectRef;
  bytes: Uint8Array;
};

export type Deriver = (
  binding: Binding,
  capture: Uint8Array,
) => Promise<DerivedOutput[]>;

export type Performer = (
  job: FetchJob,
  binding: Binding,
  target: Resource,
  signal?: AbortSignal,
) => Promise<Capture>;

function canonical(value: unknown): string {
  if (Array.isArray(value)) return "[" + value.map(canonical).join(",") + "]";
  if (value && typeof value === "object") {
    return "{" + Object.keys(value).sort().map((key) =>
      JSON.stringify(key) + ":" +
      canonical((value as Record<string, unknown>)[key])
    ).join(",") + "}";
  }
  return JSON.stringify(value ?? null);
}

function encodeBase64(bytes: Uint8Array): string {
  let result = "";
  for (let offset = 0; offset < bytes.length; offset += 24_576) {
    const chunk = bytes.subarray(offset, offset + 24_576);
    result += btoa(String.fromCharCode(...chunk));
  }
  return result;
}

export async function captureDocument(
  capture: Capture,
  jobId: string,
): Promise<Uint8Array> {
  return new TextEncoder().encode(JSON.stringify({
    schema_version: 1,
    job_id: jobId,
    observed_at: capture.observed_at ?? new Date().toISOString(),
    status: capture.status,
    final_url: capture.final_url,
    content_type: capture.content_type,
    body_sha256: await sha256(capture.body),
    body_base64: encodeBase64(capture.body),
    ...(capture.archive ? { archive: capture.archive.receipt } : {}),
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
  derive?: Deriver,
): Promise<void> {
  const args = argumentsFrom(process.argv.slice(2));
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

  const authPath = process.env.SACT_AUTH_TOKEN_FILE ??
    "/run/valle/service-runtime/auth-token";
  const secret = (await readFile(authPath, "utf8")).replace(/\n$/, "");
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
  const server = await serve(
    hostname,
    Number(portText),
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
        // A retry returns the capture recorded for its idempotency key rather
        // than fetching the target again.
        const key = await sha256(new TextEncoder().encode(canonical([
          config.deployment_id,
          request.headers.get("x-valle-space-id"),
          bindingId,
          invocation.idempotency_key,
        ])));
        const fingerprint = await sha256(new TextEncoder().encode(canonical([
          invocation.inputs[0].object,
          binding,
          invocation.execution.scope,
        ])));
        const result = (outputs: Output[]) =>
          responseJson({ schema_version: 1, outputs }, requestId);
        const recorded = await lookupReceipt(
          store,
          binding,
          key,
          fingerprint,
          controller.signal,
        );
        if (recorded) return result(recorded);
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
        if (!browser && (binding.require_archive || target.proxy_token)) {
          job.observation_key = key;
        }
        const capture = await perform(job, binding, target, controller.signal);
        const output = await captureDocument(capture, invocation.job_id);
        const derived = derive ? await derive(binding, output) : [];
        const object = await writeOutput(
          store,
          binding,
          output,
          controller.signal,
        );
        for (const extra of derived) {
          await putImmutable(store, extra.object, extra.bytes, controller.signal);
        }
        return result(
          await commitReceipt(
            store,
            binding,
            key,
            fingerprint,
            [
              { contract: binding.output_contract, object, emitted_records: 1 },
              ...derived.map((extra) => ({
                contract: extra.contract,
                object: extra.object,
                emitted_records: 1,
              })),
            ],
            controller.signal,
          ),
        );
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
  process.on("SIGTERM", stop);
  process.on("SIGINT", stop);
  await server.finished;
}

export type JsonObject = Record<string, unknown>;

export type Resource = {
  schema_version: 1;
  resource_id: string;
  kind: "minio" | "http_target";
  endpoint?: string;
  region?: string;
  access_key_id?: string;
  secret_access_key?: string;
  session_token?: string;
  allow_http?: boolean;
  base_url?: string;
  headers?: Record<string, string>;
  proxy_url?: string;
  /** Vproxy runner-egress token: proxy auth and capture submission. */
  proxy_token?: string;
  /** PEM CA that signs the proxy's TLS listener certificate. */
  proxy_ca_pem?: string;
};

export type Binding = {
  input_contract: string;
  output_contract: string;
  target_connection_id: string;
  require_archive?: boolean;
  store_connection_id: string;
  store_id: string;
  bucket: string;
  input_prefix: string;
  output_prefix: string;
  allowed_paths: string[];
  methods?: string[];
  user_agent: string;
  maximum_input_bytes: number;
  maximum_output_bytes: number;
  timeout_ms: number;
  // Opt-in: also publish a verified capture body as an immutable PDF.
  document_pdf?: DocumentPdf;
};

export type DocumentPdf = {
  output_contract: string;
  output_prefix: string;
  maximum_document_bytes: number;
};

export type Config = {
  schema_version: 1;
  deployment_id: string;
  service_id: string;
  runtime: {
    listen_address: string;
    maximum_in_flight: number;
    shutdown_grace_seconds: number;
    request_timeout_seconds: number;
  };
  progress: { maximum_detail: string };
  bindings: Record<string, Binding>;
};

export type ObjectRef = {
  store_id: string;
  bucket: string;
  object_key: string;
  digest: { algorithm: "sha256" | "blake3"; hex: string };
  size_bytes: number;
  media_type: string;
};

export type Invocation = {
  schema_version: number;
  job_id: string;
  idempotency_key: string;
  execution: JsonObject;
  binding_id: string;
  inputs: Array<{ contract: string; object: ObjectRef }>;
};

export type FetchJob = {
  schema_version: 1;
  path: string;
  query?: Record<string, string>;
  method?: "GET" | "POST";
  body_json?: unknown;
  wait_for_selector?: string;
  /** Acquisition identity; with a proxy token, the capture is archived. */
  observation_key?: string;
};

export type Capture = {
  status: number;
  final_url: string;
  content_type: string;
  body: Uint8Array;
  /** Response headers as received (lowercase names), for archive provenance. */
  response_headers?: [string, string][];
  observed_at?: string;
  /** Set only after the WARC and Vnet's index are committed. */
  archive?: { capture_id: string; sha256: string; replayed: boolean; receipt: ArchiveReceipt };
}

export type ArchiveReceipt = {
  schema_version: 1;
  capture_id: string;
  fetch_key: string;
  job_id: string;
  attempt_id: string;
  namespace: string;
  warc_record_id: string;
  payload_sha256: string;
  payload_bytes: number;
  warc_record_sha256: string;
  warc_record_bytes: number;
  parquet: { store: string; key: string; row: number };
  index_key: string;
  committed_at: string;
};

export class ServiceFailure extends Error {
  status: number;
  code: string;
  retryable: boolean;
  constructor(
    status: number,
    code: string,
    retryable: boolean,
    message: string,
  ) {
    super(message);
    this.status = status;
    this.code = code;
    this.retryable = retryable;
  }
}

export function fail(message: string): never {
  throw new Error(message);
}

export function assertObject(value: unknown, label: string): JsonObject {
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    return fail(label + " must be an object");
  }
  return value as JsonObject;
}

export function exactKeys(
  value: JsonObject,
  allowed: string[],
  label: string,
): void {
  for (const key of Object.keys(value)) {
    if (!allowed.includes(key)) fail(label + " has unknown field " + key);
  }
}

export function text(value: unknown, label: string): string {
  if (typeof value !== "string" || value.length === 0) {
    fail(label + " must be text");
  }
  return value;
}

export function bounded(
  value: unknown,
  label: string,
  min: number,
  max: number,
): number {
  if (
    !Number.isInteger(value) || (value as number) < min ||
    (value as number) > max
  ) {
    fail(label + " must be an integer between " + min + " and " + max);
  }
  return value as number;
}

export function token(value: unknown, label: string): string {
  const result = text(value, label);
  if (!/^[A-Za-z0-9_.:-]{1,512}$/.test(result)) fail(label + " is invalid");
  return result;
}

export function prefix(value: unknown, label: string): string {
  const result = text(value, label);
  if (
    result.startsWith("/") || result.endsWith("/") || result.split("/").some(
      (part) =>
        !/^[A-Za-z0-9_.-]+$/.test(part) || part === "." || part === "..",
    )
  ) fail(label + " is invalid");
  return result;
}

export function validatePath(path: unknown, allowedPaths: string[]): string {
  const result = text(path, "path");
  if (
    !result.startsWith("/") || result.startsWith("//") ||
    result.includes("\\") ||
    result.includes("%") ||
    result.includes("?") || result.includes("#") ||
    result.split("/").some((part) => part === "." || part === "..")
  ) {
    throw new ServiceFailure(
      400,
      "invalid_request",
      false,
      "invalid target path",
    );
  }
  if (
    !allowedPaths.some((allowed) =>
      result === allowed ||
      (allowed.endsWith("/") && result.startsWith(allowed))
    )
  ) {
    throw new ServiceFailure(
      403,
      "forbidden",
      false,
      "path is outside the target binding",
    );
  }
  return result;
}

export function validateJob(
  value: unknown,
  binding: Binding,
  browser: boolean,
): FetchJob {
  try {
    const job = assertObject(value, "job");
    exactKeys(job, [
      "schema_version",
      "path",
      "query",
      "method",
      "body_json",
      "wait_for_selector",
      "observation_key",
    ], "job");
    if (job.schema_version !== 1) fail("unsupported job schema");
    validatePath(job.path, binding.allowed_paths);
    const method = job.method ?? "GET";
    if (method !== "GET" && method !== "POST") fail("unsupported method");
    if (!(binding.methods ?? ["GET"]).includes(method)) {
      fail("method is not allowed");
    }
    if (browser && (method !== "GET" || job.body_json !== undefined)) {
      fail("browser jobs must use GET");
    }
    if (method === "GET" && job.body_json !== undefined) {
      fail("GET cannot carry a body");
    }
    if (job.query !== undefined) {
      const query = assertObject(job.query, "query");
      if (
        Object.keys(query).length > 32 || Object.entries(query).some(
          ([key, value]) =>
            key.length > 128 || typeof value !== "string" ||
            value.length > 2048,
        )
      ) fail("query is too large");
    }
    if (
      job.observation_key !== undefined &&
      (typeof job.observation_key !== "string" ||
        !/^[\x21-\x7e]{1,256}$/.test(job.observation_key))
    ) {
      fail("invalid observation key");
    }
    if (
      job.wait_for_selector !== undefined &&
      (typeof job.wait_for_selector !== "string" ||
        job.wait_for_selector.length > 256)
    ) {
      fail("invalid wait selector");
    }
    if (
      new TextEncoder().encode(JSON.stringify(job)).length >
        binding.maximum_input_bytes
    ) {
      fail("job exceeds input limit");
    }
    return job as unknown as FetchJob;
  } catch (error) {
    if (error instanceof ServiceFailure) throw error;
    throw new ServiceFailure(
      400,
      "invalid_request",
      false,
      "invalid target job",
    );
  }
}

export function targetUrl(
  resource: Resource,
  job: FetchJob,
  binding: Binding,
): URL {
  const base = new URL(text(resource.base_url, "target base_url"));
  const path = validatePath(job.path, binding.allowed_paths);
  const url = new URL(path, base);
  if (url.origin !== base.origin) {
    throw new ServiceFailure(403, "forbidden", false, "target origin changed");
  }
  validatePath(url.pathname, binding.allowed_paths);
  for (const [key, value] of Object.entries(job.query ?? {})) {
    url.searchParams.set(key, value);
  }
  return url;
}

export async function sha256(bytes: Uint8Array): Promise<string> {
  const digest = await crypto.subtle.digest("SHA-256", bytes as BufferSource);
  return Array.from(
    new Uint8Array(digest),
    (part) => part.toString(16).padStart(2, "0"),
  ).join("");
}

export function safeEqual(a: string, b: string): boolean {
  const left = new TextEncoder().encode(a);
  const right = new TextEncoder().encode(b);
  let difference = left.length ^ right.length;
  for (let i = 0; i < Math.max(left.length, right.length); i++) {
    difference |= (left[i] ?? 0) ^ (right[i] ?? 0);
  }
  return difference === 0;
}

export async function boundedBody(
  response: Response,
  maximum: number,
  signal?: AbortSignal,
): Promise<Uint8Array> {
  const declared = Number(response.headers.get("content-length"));
  if (Number.isFinite(declared) && declared > maximum) {
    throw new ServiceFailure(
      400,
      "result_too_large",
      false,
      "target response exceeds binding limit",
    );
  }
  const reader = response.body?.getReader();
  if (!reader) return new Uint8Array();
  const abort = () => {
    void reader.cancel();
  };
  signal?.addEventListener("abort", abort, { once: true });
  const chunks: Uint8Array[] = [];
  let length = 0;
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      length += value.length;
      if (length > maximum) {
        await reader.cancel();
        throw new ServiceFailure(
          400,
          "result_too_large",
          false,
          "target response exceeds binding limit",
        );
      }
      chunks.push(value);
    }
  } finally {
    signal?.removeEventListener("abort", abort);
    reader.releaseLock();
  }
  const result = new Uint8Array(length);
  let offset = 0;
  for (const chunk of chunks) {
    result.set(chunk, offset);
    offset += chunk.length;
  }
  return result;
}

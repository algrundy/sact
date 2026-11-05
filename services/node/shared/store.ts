import { blake3 } from "@noble/hashes/blake3.js";
import {
  type Binding,
  boundedBody,
  type ObjectRef,
  type Resource,
  ServiceFailure,
  sha256,
} from "./common.ts";

const encoder = new TextEncoder();

async function hmac(key: Uint8Array, data: string): Promise<Uint8Array> {
  const imported = await crypto.subtle.importKey(
    "raw",
    key as BufferSource,
    { name: "HMAC", hash: "SHA-256" },
    false,
    ["sign"],
  );
  return new Uint8Array(
    await crypto.subtle.sign("HMAC", imported, encoder.encode(data)),
  );
}

function hex(bytes: Uint8Array): string {
  return Array.from(bytes, (byte) => byte.toString(16).padStart(2, "0")).join(
    "",
  );
}

function uriPath(bucket: string, key?: string): string {
  const segments = [bucket, ...(key ? key.split("/") : [])];
  return "/" +
    segments.map((part) =>
      encodeURIComponent(part).replace(
        /[!'()*]/g,
        (character) => "%" + character.charCodeAt(0).toString(16).toUpperCase(),
      )
    ).join("/");
}

async function signedRequest(
  resource: Resource,
  method: "GET" | "PUT" | "HEAD",
  bucket: string,
  key?: string,
  body: Uint8Array = new Uint8Array(),
  mediaType?: string,
  signal?: AbortSignal,
  createOnly = false,
): Promise<Response> {
  const endpoint = new URL(resource.endpoint!);
  const path = uriPath(bucket, key);
  const url = new URL(path, endpoint);
  const now = new Date().toISOString().replace(/[:-]|\.\d{3}/g, "");
  const day = now.slice(0, 8);
  const region = resource.region!;
  const payloadHash = await sha256(body);
  const headers: Record<string, string> = {
    host: url.host,
    "x-amz-content-sha256": payloadHash,
    "x-amz-date": now,
  };
  if (resource.session_token) {
    headers["x-amz-security-token"] = resource.session_token;
  }
  if (mediaType) headers["content-type"] = mediaType;
  if (createOnly) headers["if-none-match"] = "*";
  const names = Object.keys(headers).sort();
  const canonicalHeaders = names.map((name) =>
    name + ":" + headers[name].trim() + "\n"
  ).join("");
  const scope = day + "/" + region + "/s3/aws4_request";
  const canonical = [
    method,
    path,
    "",
    canonicalHeaders,
    names.join(";"),
    payloadHash,
  ].join("\n");
  const stringToSign = [
    "AWS4-HMAC-SHA256",
    now,
    scope,
    await sha256(encoder.encode(canonical)),
  ].join("\n");
  let keyBytes = await hmac(
    encoder.encode("AWS4" + resource.secret_access_key!),
    day,
  );
  keyBytes = await hmac(keyBytes, region);
  keyBytes = await hmac(keyBytes, "s3");
  keyBytes = await hmac(keyBytes, "aws4_request");
  const signature = hex(await hmac(keyBytes, stringToSign));
  const outbound: Record<string, string> = { ...headers };
  delete outbound.host;
  outbound.authorization = "AWS4-HMAC-SHA256 Credential=" +
    resource.access_key_id + "/" + scope + ", SignedHeaders=" +
    names.join(";") + ", Signature=" + signature;
  return await fetch(url, {
    method,
    headers: outbound,
    body: method === "PUT" ? body as BodyInit : undefined,
    redirect: "manual",
    signal: signal ?? AbortSignal.timeout(60_000),
  });
}

function assertRoute(object: ObjectRef, binding: Binding): void {
  if (
    object.store_id !== binding.store_id || object.bucket !== binding.bucket ||
    !object.object_key.startsWith(binding.input_prefix + "/") ||
    !/^([a-f0-9]{64})$/.test(object.digest?.hex ?? "") ||
    // Valle ingress addresses objects by BLAKE3; either digest is verified.
    (object.digest?.algorithm !== "sha256" &&
      object.digest?.algorithm !== "blake3") ||
    !Number.isSafeInteger(object.size_bytes) ||
    object.size_bytes < 1 || object.size_bytes > binding.maximum_input_bytes ||
    object.media_type !== "application/json"
  ) {
    throw new ServiceFailure(
      403,
      "forbidden",
      false,
      "input object is outside the binding",
    );
  }
}

export async function readInput(
  resource: Resource,
  binding: Binding,
  object: ObjectRef,
  signal?: AbortSignal,
): Promise<Uint8Array> {
  assertRoute(object, binding);
  let response: Response;
  try {
    response = await signedRequest(
      resource,
      "GET",
      binding.bucket,
      object.object_key,
      undefined,
      undefined,
      signal,
    );
  } catch {
    throw new ServiceFailure(
      503,
      "backend_unavailable",
      true,
      "object store is unavailable",
    );
  }
  if (!response.ok) {
    throw new ServiceFailure(
      503,
      "backend_unavailable",
      true,
      "input object could not be read",
    );
  }
  const bytes = await boundedBody(
    response,
    binding.maximum_input_bytes,
    signal,
  );
  if (
    !(await digestMatches(object, bytes))
  ) {
    throw new ServiceFailure(
      400,
      "invalid_request",
      false,
      "input object does not match its reference",
    );
  }
  return bytes;
}

export async function writeOutput(
  resource: Resource,
  binding: Binding,
  bytes: Uint8Array,
  signal?: AbortSignal,
): Promise<ObjectRef> {
  if (bytes.length < 1 || bytes.length > binding.maximum_output_bytes) {
    throw new ServiceFailure(
      400,
      "result_too_large",
      false,
      "capture exceeds binding limit",
    );
  }
  const digest = await sha256(bytes);
  const objectKey = binding.output_prefix + "/" + digest;
  let response: Response;
  try {
    response = await signedRequest(
      resource,
      "PUT",
      binding.bucket,
      objectKey,
      bytes,
      "application/vnd.valle.target-capture+json",
      signal,
    );
  } catch {
    throw new ServiceFailure(
      503,
      "commit_unknown",
      true,
      "capture commit could not be confirmed",
    );
  }
  if (!response.ok) {
    throw new ServiceFailure(
      503,
      "backend_unavailable",
      true,
      "capture could not be stored",
    );
  }
  return {
    store_id: binding.store_id,
    bucket: binding.bucket,
    object_key: objectKey,
    digest: { algorithm: "sha256", hex: digest },
    size_bytes: bytes.length,
    media_type: "application/vnd.valle.target-capture+json",
  };
}

export async function probeStore(
  resource: Resource,
  bucket: string,
): Promise<void> {
  const response = await signedRequest(resource, "HEAD", bucket);
  if (!response.ok) {
    throw new ServiceFailure(
      503,
      "backend_unavailable",
      true,
      "object store is unavailable",
    );
  }
}

export type Output = {
  contract: string;
  object: ObjectRef;
  emitted_records: number;
};

export type Receipt = {
  schema_version: 1;
  fingerprint: string;
  outputs: Output[];
};

const captureMediaType = "application/vnd.valle.target-capture+json";

export async function digestMatches(
  object: ObjectRef,
  bytes: Uint8Array,
): Promise<boolean> {
  if (bytes.length !== object.size_bytes) return false;
  if (object.digest.algorithm === "sha256") {
    return await sha256(bytes) === object.digest.hex;
  }
  if (object.digest.algorithm === "blake3") {
    return Array.from(
      blake3(bytes),
      (byte) => byte.toString(16).padStart(2, "0"),
    ).join("") === object.digest.hex;
  }
  return false;
}

function receiptKey(binding: Binding, key: string): string {
  if (!/^[a-f0-9]{64}$/.test(key)) {
    throw new ServiceFailure(500, "internal_error", false, "invalid receipt");
  }
  return binding.output_prefix + "/commits/" + key + ".json";
}

// Each contract this binding emits has exactly one key and media type shape.
function expectedOutput(binding: Binding, output: Output): boolean {
  const object = output.object;
  if (
    !object || object.store_id !== binding.store_id ||
    object.bucket !== binding.bucket || output.emitted_records !== 1 ||
    !/^[a-f0-9]{64}$/.test(object.digest?.hex ?? "") ||
    !Number.isSafeInteger(object.size_bytes) || object.size_bytes < 1 ||
    object.size_bytes > binding.maximum_output_bytes
  ) return false;
  if (output.contract === binding.output_contract) {
    return object.digest.algorithm === "sha256" &&
      object.media_type === captureMediaType &&
      object.object_key === binding.output_prefix + "/" + object.digest.hex;
  }
  const document = binding.document_pdf;
  return !!document && output.contract === document.output_contract &&
    object.digest.algorithm === "blake3" &&
    object.media_type === "application/pdf" &&
    object.size_bytes <= document.maximum_document_bytes &&
    object.object_key ===
      document.output_prefix + "/blake3/" + object.digest.hex + ".pdf";
}

async function getObject(
  resource: Resource,
  bucket: string,
  key: string,
  maximum: number,
  signal?: AbortSignal,
): Promise<Uint8Array | null> {
  let response: Response;
  try {
    response = await signedRequest(
      resource,
      "GET",
      bucket,
      key,
      undefined,
      undefined,
      signal,
    );
  } catch {
    throw new ServiceFailure(
      503,
      "backend_unavailable",
      true,
      "object store is unavailable",
    );
  }
  if (response.status === 404) {
    await response.body?.cancel();
    return null;
  }
  if (!response.ok) {
    await response.body?.cancel();
    throw new ServiceFailure(
      503,
      "backend_unavailable",
      true,
      "object could not be read",
    );
  }
  return await boundedBody(response, maximum, signal);
}

// Writes a content-addressed object create-only. An existing object at the
// key is accepted only if its bytes match the reference exactly.
export async function putImmutable(
  resource: Resource,
  object: ObjectRef,
  bytes: Uint8Array,
  signal?: AbortSignal,
): Promise<void> {
  let response: Response | undefined;
  try {
    response = await signedRequest(
      resource,
      "PUT",
      object.bucket,
      object.object_key,
      bytes,
      object.media_type,
      signal,
      true,
    );
  } catch {
    // Unknown outcome: reconcile below.
  }
  if (response?.ok) return;
  await response?.body?.cancel();
  if (response && response.status !== 412 && response.status !== 409) {
    throw new ServiceFailure(
      503,
      "backend_unavailable",
      true,
      "output could not be stored",
    );
  }
  const stored = await getObject(
    resource,
    object.bucket,
    object.object_key,
    object.size_bytes,
    signal,
  );
  if (!stored || !(await digestMatches(object, stored))) {
    throw new ServiceFailure(
      503,
      "commit_unknown",
      true,
      "output commit could not be confirmed",
    );
  }
}

// Returns the output set already committed for this idempotency key,
// verifying the receipt fingerprint and every referenced object's bytes.
export async function lookupReceipt(
  resource: Resource,
  binding: Binding,
  key: string,
  fingerprint: string,
  signal?: AbortSignal,
): Promise<Output[] | null> {
  const bytes = await getObject(
    resource,
    binding.bucket,
    receiptKey(binding, key),
    65_536,
    signal,
  );
  if (!bytes) return null;
  let receipt: Receipt;
  try {
    receipt = JSON.parse(new TextDecoder().decode(bytes));
  } catch {
    throw new ServiceFailure(500, "internal_error", false, "invalid receipt");
  }
  if (receipt.fingerprint !== fingerprint) {
    throw new ServiceFailure(
      409,
      "idempotency_conflict",
      false,
      "idempotency key was used for different work",
    );
  }
  const expected = 1 + (binding.document_pdf ? 1 : 0);
  if (
    receipt.schema_version !== 1 || !Array.isArray(receipt.outputs) ||
    receipt.outputs.length !== expected ||
    new Set(receipt.outputs.map((output) => output?.contract)).size !==
      expected ||
    !receipt.outputs.every((output) => expectedOutput(binding, output))
  ) {
    throw new ServiceFailure(500, "internal_error", false, "invalid receipt");
  }
  for (const { object } of receipt.outputs) {
    const stored = await getObject(
      resource,
      object.bucket,
      object.object_key,
      object.size_bytes,
      signal,
    );
    if (!stored || !(await digestMatches(object, stored))) {
      throw new ServiceFailure(
        503,
        "commit_unknown",
        true,
        "recorded output could not be verified",
      );
    }
  }
  return receipt.outputs;
}

// Records the output set create-only, after every object is stored. If
// another attempt committed first, its outputs are the result; a fetched
// response is never replaced after the fact.
export async function commitReceipt(
  resource: Resource,
  binding: Binding,
  key: string,
  fingerprint: string,
  outputs: Output[],
  signal?: AbortSignal,
): Promise<Output[]> {
  const receipt: Receipt = { schema_version: 1, fingerprint, outputs };
  let response: Response | undefined;
  try {
    response = await signedRequest(
      resource,
      "PUT",
      binding.bucket,
      receiptKey(binding, key),
      encoder.encode(JSON.stringify(receipt)),
      "application/json",
      signal,
      true,
    );
  } catch {
    // Unknown outcome: reconcile below.
  }
  if (response?.ok) return outputs;
  await response?.body?.cancel();
  if (response && response.status !== 412 && response.status !== 409) {
    throw new ServiceFailure(
      503,
      "backend_unavailable",
      true,
      "output receipt could not be stored",
    );
  }
  const winner = await lookupReceipt(
    resource,
    binding,
    key,
    fingerprint,
    signal,
  );
  if (!winner) {
    throw new ServiceFailure(
      503,
      "commit_unknown",
      true,
      "output commit could not be confirmed",
    );
  }
  return winner;
}

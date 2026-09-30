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
    object.digest?.algorithm !== "sha256" ||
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
    bytes.length !== object.size_bytes ||
    await sha256(bytes) !== object.digest.hex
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

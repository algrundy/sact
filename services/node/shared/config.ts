import { readdir, readFile, stat } from "node:fs/promises";
import {
  assertObject,
  type Binding,
  bounded,
  type Config,
  exactKeys,
  fail,
  prefix,
  type Resource,
  text,
  token,
  validatePath,
} from "./common.ts";

export type Loaded = {
  config: Config;
  resources: Map<string, Resource>;
};

function checkUrl(value: unknown, label: string, allowHttp: boolean): URL {
  const url = new URL(text(value, label));
  if (
    (url.protocol !== "https:" && !(allowHttp && url.protocol === "http:")) ||
    url.username || url.password || url.hash || url.search
  ) fail(label + " is invalid");
  return url;
}

function validateResource(value: unknown, expectedId: string): Resource {
  const data = assertObject(value, "resource");
  exactKeys(data, [
    "schema_version",
    "resource_id",
    "kind",
    "endpoint",
    "region",
    "access_key_id",
    "secret_access_key",
    "session_token",
    "allow_http",
    "base_url",
    "headers",
    "proxy_url",
    "proxy_token",
    "proxy_ca_pem",
  ], "resource");
  if (data.schema_version !== 1 || data.resource_id !== expectedId) {
    fail("resource identity mismatch");
  }
  if (data.allow_http !== undefined && typeof data.allow_http !== "boolean") {
    fail("invalid allow_http");
  }
  const allowHttp = data.allow_http === true;
  if (data.kind === "minio") {
    const endpoint = checkUrl(data.endpoint, "storage endpoint", allowHttp);
    if (endpoint.pathname !== "/") fail("storage endpoint must be an origin");
    token(data.region, "region");
    text(data.access_key_id, "access key id");
    text(data.secret_access_key, "secret access key");
    if (data.session_token !== undefined) {
      text(data.session_token, "session token");
    }
  } else if (data.kind === "http_target") {
    const base = checkUrl(data.base_url, "target base_url", allowHttp);
    if (base.pathname !== "/" || base.search) {
      fail("target base_url must be an origin");
    }
    if (data.headers !== undefined) {
      const headers = assertObject(data.headers, "target headers");
      if (Object.keys(headers).length > 16) fail("too many target headers");
      for (const [key, value] of Object.entries(headers)) {
        if (
          !/^[a-z0-9-]{1,64}$/i.test(key) ||
          /^(host|content-length|connection|proxy-authorization|user-agent)$/i
            .test(key) ||
          typeof value !== "string" || value.length > 4096 ||
          /[\r\n]/.test(value)
        ) fail("invalid target header");
      }
    }
    if (data.proxy_url !== undefined) {
      checkUrl(data.proxy_url, "proxy_url", allowHttp);
    }
    if (data.proxy_token !== undefined) {
      if (
        data.proxy_url === undefined || typeof data.proxy_token !== "string" ||
        !/^[\x21-\x7e]{16,1024}$/.test(data.proxy_token)
      ) fail("invalid proxy_token");
    }
    if (data.proxy_ca_pem !== undefined) {
      if (
        data.proxy_url === undefined || typeof data.proxy_ca_pem !== "string" ||
        data.proxy_ca_pem.length > 16384 ||
        !data.proxy_ca_pem.trimStart().startsWith("-----BEGIN CERTIFICATE-----")
      ) fail("invalid proxy_ca_pem");
    }
  } else {
    fail("unsupported resource kind");
  }
  return data as unknown as Resource;
}

function validateBinding(
  value: unknown,
  id: string,
  browser: boolean,
): Binding {
  const data = assertObject(value, "binding");
  exactKeys(data, [
    "input_contract",
    "output_contract",
    "target_connection_id",
    "require_archive",
    "store_connection_id",
    "store_id",
    "bucket",
    "input_prefix",
    "output_prefix",
    "allowed_paths",
    "methods",
    "user_agent",
    "maximum_input_bytes",
    "maximum_output_bytes",
    "timeout_ms",
    "document_pdf",
  ], "binding");
  token(id, "binding id");
  for (
    const key of [
      "input_contract",
      "output_contract",
      "target_connection_id",
      "store_connection_id",
      "store_id",
      "bucket",
    ]
  ) token(data[key], key);
  prefix(data.input_prefix, "input_prefix");
  prefix(data.output_prefix, "output_prefix");
  if (
    !Array.isArray(data.allowed_paths) || data.allowed_paths.length < 1 ||
    data.allowed_paths.length > 32
  ) fail("invalid allowed_paths");
  for (const path of data.allowed_paths) validatePath(path, [path]);
  if (
    data.methods !== undefined &&
    (!Array.isArray(data.methods) || data.methods.length === 0 ||
      data.methods.some((method) => method !== "GET" && method !== "POST"))
  ) {
    fail("invalid methods");
  }
  if (
    browser && Array.isArray(data.methods) &&
    data.methods.some((method: unknown) => method !== "GET")
  ) {
    fail("browser binding supports GET only");
  }
  const userAgent = text(data.user_agent, "user_agent");
  if (userAgent.length > 512 || /[\r\n]/.test(userAgent)) {
    fail("invalid user_agent");
  }
  bounded(data.maximum_input_bytes, "maximum_input_bytes", 1, 1_048_576);
  bounded(data.maximum_output_bytes, "maximum_output_bytes", 1, 16_777_216);
  bounded(data.timeout_ms, "timeout_ms", 100, 300_000);
  if (data.document_pdf !== undefined) {
    if (browser) fail("browser binding cannot publish documents");
    const document = assertObject(data.document_pdf, "document_pdf");
    exactKeys(document, [
      "output_contract",
      "output_prefix",
      "maximum_document_bytes",
    ], "document_pdf");
    token(document.output_contract, "document output_contract");
    if (document.output_contract === data.output_contract) {
      fail("document output_contract must differ from the capture contract");
    }
    const documentPrefix = prefix(document.output_prefix, "document prefix");
    for (const other of [data.input_prefix, data.output_prefix] as string[]) {
      if (
        documentPrefix === other || documentPrefix.startsWith(other + "/") ||
        other.startsWith(documentPrefix + "/")
      ) fail("document prefix overlaps another binding prefix");
    }
    bounded(
      document.maximum_document_bytes,
      "maximum_document_bytes",
      1,
      data.maximum_output_bytes as number,
    );
  }
  return data as unknown as Binding;
}

export function validateConfig(
  value: unknown,
  expectedService: string,
  browser: boolean,
): Config {
  const data = assertObject(value, "configuration");
  exactKeys(data, [
    "schema_version",
    "deployment_id",
    "service_id",
    "runtime",
    "progress",
    "bindings",
  ], "configuration");
  if (data.schema_version !== 1) fail("unsupported configuration schema");
  token(data.deployment_id, "deployment_id");
  if (data.service_id !== expectedService) fail("wrong service_id");
  const runtime = assertObject(data.runtime, "runtime");
  exactKeys(runtime, [
    "listen_address",
    "maximum_in_flight",
    "shutdown_grace_seconds",
    "request_timeout_seconds",
  ], "runtime");
  const listen = text(runtime.listen_address, "listen_address");
  if (
    !/^[^:]+:\d{1,5}$/.test(listen) || Number(listen.split(":").at(-1)) > 65535
  ) {
    fail("invalid listen_address");
  }
  bounded(runtime.maximum_in_flight, "maximum_in_flight", 1, 1024);
  bounded(runtime.shutdown_grace_seconds, "shutdown_grace_seconds", 1, 3600);
  bounded(runtime.request_timeout_seconds, "request_timeout_seconds", 1, 3600);
  const progress = assertObject(data.progress, "progress");
  exactKeys(progress, ["maximum_detail"], "progress");
  if (
    !["disabled", "lifecycle", "detailed"].includes(
      String(progress.maximum_detail),
    )
  ) {
    fail("invalid progress ceiling");
  }
  const bindings = assertObject(data.bindings, "bindings");
  if (Object.keys(bindings).length === 0) {
    fail("at least one binding is required");
  }
  for (const [id, binding] of Object.entries(bindings)) {
    validateBinding(binding, id, browser);
  }
  return data as unknown as Config;
}

export async function load(
  configPath: string,
  resourceDir: string,
  serviceId: string,
  browser: boolean,
): Promise<Loaded> {
  const config = validateConfig(
    JSON.parse(await readFile(configPath, "utf8")),
    serviceId,
    browser,
  );
  const resources = new Map<string, Resource>();
  for (const name of await readdir(resourceDir)) {
    if (name.startsWith(".") || name.endsWith(".example.json")) {
      continue;
    }
    if (!name.endsWith(".json")) fail("unexpected resource file");
    const path = resourceDir + "/" + name;
    if (!(await stat(path)).isFile()) fail("resource is not a file");
    const id = name.slice(0, -5);
    token(id, "resource id");
    if (resources.has(id)) fail("duplicate resource id");
    resources.set(
      id,
      validateResource(JSON.parse(await readFile(path, "utf8")), id),
    );
  }
  const used = new Set<string>();
  for (const binding of Object.values(config.bindings)) {
    const target = resources.get(binding.target_connection_id);
    if (binding.require_archive !== undefined && typeof binding.require_archive !== "boolean") {
      fail("invalid require_archive");
    }
    if (binding.require_archive && (!target?.proxy_url || !target.proxy_token)) {
      fail("archive binding requires a sealed proxy endpoint and token");
    }
    const store = resources.get(binding.store_connection_id);
    if (target?.kind !== "http_target" || store?.kind !== "minio") {
      fail("binding references a missing or wrong-kind resource");
    }
    used.add(binding.target_connection_id);
    used.add(binding.store_connection_id);
  }
  for (const id of resources.keys()) {
    if (!used.has(id)) fail("unused resource " + id);
  }
  return { config, resources };
}

export function argumentsFrom(
  argv: string[],
): { action: string; config: string; resources: string } {
  const action = argv[0] ?? "serve";
  if (action !== "check-config" && action !== "serve") {
    fail("expected check-config or serve");
  }
  let config = "/run/valle/config/service.json";
  let resources = "/run/valle/resources";
  for (let i = 1; i < argv.length; i += 2) {
    if (argv[i] === "--config" && argv[i + 1]) config = argv[i + 1];
    else if (argv[i] === "--resources" && argv[i + 1]) resources = argv[i + 1];
    else fail("unknown or incomplete argument");
  }
  return { action, config, resources };
}

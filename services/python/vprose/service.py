"""Synchronous Sact native-service adapter for the deterministic Vprose stages."""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import re
import signal
import time
import uuid
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from .engine import analyze
from .patterns import validate_patterns

TOKEN = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")
HEX = re.compile(r"^[0-9a-fA-F]{64}$")
MAX_BODY = 1_048_576


class ServiceFailure(Exception):
    def __init__(self, status: int, code: str, message: str, retryable: bool = False):
        super().__init__(message)
        self.status, self.code, self.message, self.retryable = status, code, message, retryable


def invalid(message: str) -> ServiceFailure:
    return ServiceFailure(400, "invalid_request", message)


def _exact(value: Any, keys: set[str], label: str) -> dict:
    if not isinstance(value, dict) or set(value) != keys:
        raise ValueError(f"{label} has missing or unknown fields")
    return value


def _token(value: Any, label: str) -> str:
    if not isinstance(value, str) or not TOKEN.fullmatch(value):
        raise ValueError(f"invalid {label}")
    return value


def _scope(value: Any) -> dict:
    if value == {"visibility": "public"}:
        return value
    if not isinstance(value, dict) or value.get("visibility") != "private":
        raise ValueError("invalid execution scope")
    tenant = _exact(value.get("tenant"), {"tenant_id", "cell_id", "authorization_revision"}, "tenant")
    _token(tenant["tenant_id"], "tenant id")
    _token(tenant["cell_id"], "cell id")
    if type(tenant["authorization_revision"]) is not int or tenant["authorization_revision"] < 1:
        raise ValueError("invalid authorization revision")
    return _exact(value, {"visibility", "tenant"}, "execution scope")


def _object_scope(value: Any) -> dict:
    value = _exact(value, {"connection_id", "store_id", "bucket", "prefix"}, "object scope")
    for key in ("connection_id", "store_id", "bucket"):
        _token(value[key], key)
    prefix = value["prefix"]
    if not isinstance(prefix, str) or not prefix or any(p in {"", ".", ".."} for p in prefix.split("/")) or ":" in prefix or "\\" in prefix:
        raise ValueError("unsafe object prefix")
    return value


@dataclass(frozen=True)
class Binding:
    space_id: str
    execution_scope: dict
    input_contract: str
    pattern_contract: str
    output_contract: str
    input: dict
    pattern_input: dict
    output: dict
    maximum_input_bytes: int
    maximum_pattern_bytes: int
    maximum_output_bytes: int
    config_hash: str
    # A deployment-pinned pattern set. When present the binding takes exactly
    # one input (the text) and every job reads and verifies this object.
    pinned_patterns: dict | None = None


class Application:
    def __init__(self, deployment_id: str, listen_address: str, bindings: dict[str, Binding],
                 resources: dict[str, dict], token: bytes | None = None,
                 model_package: str = "en_core_web_sm", model_version: str = "3.8.0",
                 spacy_engine: Any = None):
        self.deployment_id = deployment_id
        self.listen_address = listen_address
        self.bindings = bindings
        self.resources = resources
        self.token = token
        self.model_package = model_package
        self.model_version = model_version
        self.spacy_engine = spacy_engine
        self.clients: dict[str, Any] = {}
        self.ready = False
        self.draining = False

    def client(self, connection_id: str):
        if connection_id not in self.clients:
            import boto3
            from botocore.config import Config
            resource = self.resources[connection_id]
            self.clients[connection_id] = boto3.client(
                "s3", endpoint_url=resource["endpoint"], region_name=resource["region"],
                aws_access_key_id=resource["access_key_id"],
                aws_secret_access_key=resource["secret_access_key"],
                aws_session_token=resource.get("session_token"),
                config=Config(s3={"addressing_style": "path"}, connect_timeout=5, read_timeout=30,
                              retries={"max_attempts": 2}),
            )
        return self.clients[connection_id]

    def probe(self) -> bool:
        try:
            for binding in self.bindings.values():
                for scope in (binding.input, binding.pattern_input, binding.output):
                    self.client(scope["connection_id"]).head_bucket(Bucket=scope["bucket"])
            self.ready = True
        except Exception:
            self.ready = False
        return self.ready

    def authorize(self, headers: Any, invocation: dict) -> tuple[str, Binding]:
        bearer = headers.get("Authorization", "")
        if not self.token or not bearer.startswith("Bearer ") or not hmac.compare_digest(
            bearer[7:].encode(), self.token
        ):
            raise ServiceFailure(401, "unauthenticated", "missing or invalid service credential")
        principal = headers.get("x-valle-principal-id")
        space = headers.get("x-valle-space-id")
        deployment = headers.get("x-valle-deployment-id")
        try:
            _token(principal, "principal")
            _token(space, "space")
        except ValueError as error:
            raise ServiceFailure(401, "unauthenticated", "missing or invalid caller identity") from error
        if deployment != self.deployment_id:
            raise ServiceFailure(403, "forbidden", "deployment identity does not match")
        try:
            _exact(invocation, {"schema_version", "job_id", "idempotency_key", "execution", "binding_id", "inputs"}, "invocation")
            if invocation["schema_version"] != 1:
                raise ValueError("unsupported invocation version")
            _token(invocation["job_id"], "job id")
            _token(invocation["idempotency_key"], "idempotency key")
            _token(invocation["binding_id"], "binding id")
            execution = _exact(invocation["execution"], {"execution_id", "trace_id", "scope", "deadline_unix_ms"}, "execution")
            _token(execution["execution_id"], "execution id")
            _token(execution["trace_id"], "trace id")
            _scope(execution["scope"])
            if execution["deadline_unix_ms"] is not None and (type(execution["deadline_unix_ms"]) is not int or execution["deadline_unix_ms"] < 0):
                raise ValueError("invalid deadline")
            if not isinstance(invocation["inputs"], list) or len(invocation["inputs"]) not in (1, 2):
                raise ValueError("Vprose requires a text object and, unless pinned, a pattern object")
        except ValueError as error:
            raise invalid("invalid native service invocation") from error
        binding = self.bindings.get(invocation["binding_id"])
        if not binding or space != binding.space_id or execution["scope"] != binding.execution_scope:
            raise ServiceFailure(403, "forbidden", "binding is not authorized")
        expected_inputs = 1 if binding.pinned_patterns else 2
        if len(invocation["inputs"]) != expected_inputs:
            raise invalid("this binding pins its pattern set" if binding.pinned_patterns
                          else "this binding requires text and pattern objects")
        if execution["deadline_unix_ms"] is not None and time.time() * 1000 > execution["deadline_unix_ms"]:
            raise ServiceFailure(504, "operation_timeout", "job deadline has passed", True)
        return invocation["binding_id"], binding

    def invoke(self, headers: Any, invocation: dict) -> dict:
        binding_id, binding = self.authorize(headers, invocation)
        try:
            typed = {}
            for item in invocation["inputs"]:
                _exact(item, {"contract", "object"}, "typed input")
                if item["contract"] in typed:
                    raise ValueError("duplicate input contract")
                typed[item["contract"]] = _validate_object(item["object"])
            if binding.pinned_patterns:
                if set(typed) != {binding.input_contract}:
                    raise ValueError("wrong input contracts")
                pattern_source = binding.pinned_patterns
                pinned_by = "binding"
            else:
                if set(typed) != {binding.input_contract, binding.pattern_contract}:
                    raise ValueError("wrong input contracts")
                pattern_source = typed[binding.pattern_contract]
                pinned_by = "invocation"
            source = typed[binding.input_contract]
            if not _contains(binding.input, source):
                raise ValueError("input outside authorized object scope")
            if not _contains(binding.pattern_input, pattern_source):
                raise ValueError("patterns outside authorized object scope")
            if source["media_type"] != "application/json" or source["size_bytes"] > binding.maximum_input_bytes:
                raise ValueError("unsupported or oversized input")
            if pattern_source["media_type"] != "application/json" or pattern_source["size_bytes"] > binding.maximum_pattern_bytes:
                raise ValueError("unsupported or oversized pattern set")
        except ValueError as error:
            raise ServiceFailure(403, "forbidden", "input reference is not authorized") from error
        if self.spacy_engine is None:
            raise ServiceFailure(503, "service_unavailable", "spaCy model is not ready", True)
        key = _hash([self.deployment_id, binding.space_id, binding_id, invocation["idempotency_key"]])
        fingerprint = _hash([source, pattern_source, self.model_package, self.model_version,
                             binding.config_hash, binding.execution_scope,
                             binding.input_contract, binding.output_contract])
        existing = self._receipt(binding, key, fingerprint)
        if existing:
            return _result(binding, existing)
        raw = self._get(binding.input, source["object_key"], binding.maximum_input_bytes)
        if raw is None:
            raise ServiceFailure(404, "not_found", "input object was not found")
        _verify(source, raw)
        pattern_bytes = self._get(binding.pattern_input, pattern_source["object_key"], binding.maximum_pattern_bytes)
        if pattern_bytes is None:
            raise ServiceFailure(404, "not_found", "pattern set was not found")
        _verify(pattern_source, pattern_bytes)
        try:
            document = json.loads(raw)
            patterns = validate_patterns(json.loads(pattern_bytes))
            manifest = analyze(document, patterns=patterns, spacy_engine=self.spacy_engine,
                               config_hash=binding.config_hash)
        except (ValueError, TypeError, UnicodeDecodeError) as error:
            raise ServiceFailure(400, "invalid_request", "invalid document or pattern input") from error
        manifest["source"] = source
        manifest["pattern_source"] = pattern_source
        # Who chose the pattern set, and the digest of the exact bytes read.
        manifest["pattern_input"] = {"contract": binding.pattern_contract, "pinned_by": pinned_by,
                                     "digest": pattern_source["digest"]}
        encoded = json.dumps(manifest, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()
        if not encoded or len(encoded) > binding.maximum_output_bytes:
            raise ServiceFailure(422, "output_limit_exceeded", "analysis exceeds binding output limit")
        digest = hashlib.sha256(encoded).hexdigest()
        output = {
            "store_id": binding.output["store_id"], "bucket": binding.output["bucket"],
            "object_key": f"{binding.output['prefix']}/blobs/{digest}.json",
            "digest": {"algorithm": "sha256", "hex": digest},
            "size_bytes": len(encoded), "media_type": "application/json",
        }
        self._put_if_absent(binding.output, output["object_key"], encoded)
        receipt = {"schema_version": 1, "fingerprint": fingerprint, "object": output,
                   "records": len(manifest["mentions"]) + len(manifest["candidate_pairs"])}
        receipt_bytes = json.dumps(receipt, sort_keys=True, separators=(",", ":")).encode()
        self._put_if_absent(binding.output, f"{binding.output['prefix']}/commits/{key}.json", receipt_bytes)
        committed = self._receipt(binding, key, fingerprint)
        if not committed:
            raise ServiceFailure(503, "commit_unknown", "could not confirm analysis commit", True)
        return _result(binding, committed)

    def _get(self, scope: dict, key: str, maximum: int) -> bytes | None:
        from botocore.exceptions import ClientError
        try:
            response = self.client(scope["connection_id"]).get_object(Bucket=scope["bucket"], Key=key)
            if response.get("ContentLength", 0) > maximum:
                raise ServiceFailure(422, "object_limit_exceeded", "stored object exceeds byte limit")
            raw = response["Body"].read(maximum + 1)
            if len(raw) > maximum:
                raise ServiceFailure(422, "object_limit_exceeded", "stored object exceeds byte limit")
            return raw
        except ClientError as error:
            if error.response.get("Error", {}).get("Code") in {"NoSuchKey", "404"}:
                return None
            raise ServiceFailure(503, "backend_unavailable", "object storage is unavailable", True) from error

    def _put_if_absent(self, scope: dict, key: str, raw: bytes) -> None:
        from botocore.exceptions import ClientError
        try:
            self.client(scope["connection_id"]).put_object(
                Bucket=scope["bucket"], Key=key, Body=raw,
                ContentType="application/json", IfNoneMatch="*",
            )
        except ClientError as error:
            if error.response.get("ResponseMetadata", {}).get("HTTPStatusCode") == 412:
                existing = self._get(scope, key, len(raw))
                if existing == raw:
                    return
                raise ServiceFailure(409, "idempotency_conflict", "existing object differs") from error
            raise ServiceFailure(503, "backend_unavailable", "object storage is unavailable", True) from error

    def _receipt(self, binding: Binding, key: str, fingerprint: str) -> dict | None:
        raw = self._get(binding.output, f"{binding.output['prefix']}/commits/{key}.json", 65_536)
        if raw is None:
            return None
        try:
            receipt = _exact(json.loads(raw), {"schema_version", "fingerprint", "object", "records"}, "receipt")
            output = _validate_object(receipt["object"])
            if receipt["schema_version"] != 1 or not _contains(binding.output, output):
                raise ValueError("invalid receipt")
            if output["size_bytes"] > binding.maximum_output_bytes or output["media_type"] != "application/json":
                raise ValueError("invalid output")
            if type(receipt["records"]) is not int or receipt["records"] < 0:
                raise ValueError("invalid record count")
        except (ValueError, TypeError, json.JSONDecodeError) as error:
            raise ServiceFailure(500, "internal_error", "invalid stored receipt") from error
        if receipt["fingerprint"] != fingerprint:
            raise ServiceFailure(409, "idempotency_conflict", "idempotency key used for different input")
        committed = self._get(binding.output, output["object_key"], binding.maximum_output_bytes)
        if committed is None:
            raise ServiceFailure(503, "commit_unknown", "committed output is missing", True)
        _verify(output, committed)
        return receipt


def _hash(value: Any) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _contains(scope: dict, ref: dict) -> bool:
    return (scope["store_id"] == ref["store_id"] and scope["bucket"] == ref["bucket"]
            and ref["object_key"].startswith(scope["prefix"] + "/"))


def _validate_object(ref: Any) -> dict:
    _exact(ref, {"store_id", "bucket", "object_key", "digest", "size_bytes", "media_type"}, "object")
    _token(ref["store_id"], "store id")
    _token(ref["bucket"], "bucket")
    key = ref["object_key"]
    if not isinstance(key, str) or not key or key.startswith("/") or "://" in key or "\\" in key or any(p in {"", ".", ".."} for p in key.split("/")):
        raise ValueError("unsafe object key")
    _exact(ref["digest"], {"algorithm", "hex"}, "digest")
    if ref["digest"]["algorithm"] not in {"sha256", "blake3"} or not isinstance(ref["digest"]["hex"], str) or not HEX.fullmatch(ref["digest"]["hex"]):
        raise ValueError("invalid digest")
    if type(ref["size_bytes"]) is not int or ref["size_bytes"] < 1 or not isinstance(ref["media_type"], str):
        raise ValueError("invalid object metadata")
    return ref


def _verify(ref: dict, raw: bytes) -> None:
    if len(raw) != ref["size_bytes"]:
        raise ServiceFailure(422, "input_digest_mismatch", "stored bytes do not match immutable reference")
    if ref["digest"]["algorithm"] == "sha256":
        actual = hashlib.sha256(raw).hexdigest()
    else:
        import blake3
        actual = blake3.blake3(raw).hexdigest()
    if actual != ref["digest"]["hex"].lower():
        raise ServiceFailure(422, "input_digest_mismatch", "stored bytes do not match immutable reference")


def _result(binding: Binding, receipt: dict) -> dict:
    return {"schema_version": 1, "outputs": [{
        "contract": binding.output_contract, "object": receipt["object"],
        "emitted_records": receipt["records"],
    }]}


def load_config(path: Path, resources_path: Path) -> Application:
    config = _exact(json.loads(path.read_text()),
                    {"schema_version", "deployment_id", "service_id", "runtime", "progress", "model", "bindings"}, "service config")
    if config["schema_version"] != 1 or config["service_id"] != "vprose":
        raise ValueError("unsupported Vprose config")
    _token(config["deployment_id"], "deployment id")
    runtime = _exact(config["runtime"], {"listen_address", "maximum_in_flight", "shutdown_grace_seconds", "request_timeout_seconds"}, "runtime")
    if runtime["maximum_in_flight"] != 1:
        raise ValueError("synchronous Vprose process accepts exactly one in-flight request")
    if not isinstance(runtime["listen_address"], str) or ":" not in runtime["listen_address"]:
        raise ValueError("invalid listen address")
    for field in ("shutdown_grace_seconds", "request_timeout_seconds"):
        if type(runtime[field]) is not int or not 1 <= runtime[field] <= 600:
            raise ValueError(f"invalid {field}")
    _exact(config["progress"], {"maximum_detail"}, "progress")
    if config["progress"]["maximum_detail"] not in {"disabled", "lifecycle", "detailed"}:
        raise ValueError("invalid progress ceiling")
    if not isinstance(config["bindings"], dict) or not config["bindings"]:
        raise ValueError("at least one binding is required")
    model = _exact(config["model"], {"package", "version"}, "model")
    if model["package"] != "en_core_web_sm" or model["version"] != "3.8.0":
        raise ValueError("this image contains only en_core_web_sm 3.8.0")
    bindings = {}
    required_connections = set()
    for binding_id, raw in config["bindings"].items():
        _token(binding_id, "binding id")
        keys = {"space_id", "execution_scope", "input_contract", "pattern_contract", "output_contract", "input", "pattern_input", "output", "limits", "stages"}
        if isinstance(raw, dict) and "pinned_patterns" in raw:
            keys.add("pinned_patterns")
        raw = _exact(raw, keys, "binding")
        limits = _exact(raw["limits"], {"maximum_input_bytes", "maximum_pattern_bytes", "maximum_output_bytes"}, "limits")
        for label, amount in limits.items():
            if type(amount) is not int or not 1 <= amount <= 32 * 1024 * 1024:
                raise ValueError(f"invalid {label}")
        if raw["stages"] != ["structure", "spacy_ner", "candidate_pairs"]:
            raise ValueError("this build requires structure, spacy_ner and candidate_pairs")
        if raw["input_contract"] == raw["pattern_contract"]:
            raise ValueError("text and pattern contracts must differ")
        input_scope = _object_scope(raw["input"])
        pattern_scope = _object_scope(raw["pattern_input"])
        output_scope = _object_scope(raw["output"])
        required_connections.update((input_scope["connection_id"], pattern_scope["connection_id"],
                                     output_scope["connection_id"]))
        pinned = None
        if "pinned_patterns" in raw:
            pin = _exact(raw["pinned_patterns"], {"contract", "object"}, "pinned patterns")
            if pin["contract"] != raw["pattern_contract"]:
                raise ValueError("pinned patterns must carry the binding's pattern contract")
            pinned = _validate_object(pin["object"])
            if not _contains(pattern_scope, pinned) or pinned["media_type"] != "application/json":
                raise ValueError("pinned patterns must be JSON inside the pattern scope")
            if pinned["size_bytes"] > limits["maximum_pattern_bytes"]:
                raise ValueError("pinned patterns exceed the pattern byte limit")
        bindings[binding_id] = Binding(
            space_id=_token(raw["space_id"], "space id"),
            execution_scope=_scope(raw["execution_scope"]),
            input_contract=_token(raw["input_contract"], "input contract"),
            pattern_contract=_token(raw["pattern_contract"], "pattern contract"),
            output_contract=_token(raw["output_contract"], "output contract"),
            input=input_scope, pattern_input=pattern_scope, output=output_scope,
            maximum_input_bytes=limits["maximum_input_bytes"],
            maximum_pattern_bytes=limits["maximum_pattern_bytes"],
            maximum_output_bytes=limits["maximum_output_bytes"],
            config_hash=_hash(raw),
            pinned_patterns=pinned,
        )
    resources = {}
    for file in resources_path.iterdir():
        if file.name.startswith(".") or file.name.endswith(".example.json"):
            continue
        if not file.is_file() or file.suffix != ".json":
            raise ValueError("unexpected resource file")
        resource = json.loads(file.read_text())
        allowed = {"schema_version", "resource_id", "kind", "endpoint", "region", "access_key_id", "secret_access_key", "allow_http"}
        if "session_token" in resource:
            allowed.add("session_token")
        _exact(resource, allowed, "resource")
        if file.stem != resource["resource_id"] or resource["kind"] != "minio" or resource["schema_version"] != 1:
            raise ValueError("invalid mounted resource")
        endpoint = urlparse(resource["endpoint"])
        if endpoint.scheme not in {"http", "https"} or not endpoint.netloc or (endpoint.scheme == "http" and resource["allow_http"] is not True):
            raise ValueError("invalid storage endpoint")
        for field in ("access_key_id", "secret_access_key", "region"):
            if not isinstance(resource[field], str) or not resource[field]:
                raise ValueError("invalid storage resource")
        resources[file.stem] = resource
    if set(resources) != required_connections:
        raise ValueError("missing or unused mounted resources")
    return Application(config["deployment_id"], runtime["listen_address"], bindings, resources,
                       model_package=model["package"], model_version=model["version"])


def serve(app: Application) -> None:
    from .spacy_engine import SpacyEngine

    app.spacy_engine = SpacyEngine(app.model_package, app.model_version)
    token_file = os.environ.get("SACT_AUTH_TOKEN_FILE")
    if not token_file:
        raise ValueError("SACT_AUTH_TOKEN_FILE must name the mounted token")
    app.token = Path(token_file).read_bytes().strip()
    if not app.token:
        raise ValueError("mounted token is empty")
    host, port = app.listen_address.rsplit(":", 1)
    server = HTTPServer((host, int(port)), _handler(app))
    server.timeout = 0.5
    if not app.probe():
        server.server_close()
        raise RuntimeError("configured object storage is unavailable at startup")

    def drain(_signum, _frame):
        app.draining = True

    signal.signal(signal.SIGTERM, drain)
    signal.signal(signal.SIGINT, drain)
    try:
        while not app.draining:
            server.handle_request()
    finally:
        server.server_close()


def _handler(app: Application):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, _format, *_args):
            # Never log paths, tokens, document text, or query strings.
            pass

        def respond(self, status: int, value: dict, request_id: str):
            raw = json.dumps(value, separators=(",", ":")).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("x-request-id", request_id)
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self):
            request_id = str(uuid.uuid4())
            if self.path == "/health/live":
                self.respond(200, {"status": "live"}, request_id)
            elif self.path == "/health/ready":
                ready = not app.draining and app.probe()
                self.respond(200 if ready else 503, {"status": "ready" if ready else "unready"}, request_id)
            elif self.path == "/v1/info":
                # Vworker's startup handshake requires service_id and deployment_id.
                self.respond(200, {"service_id": "vprose", "deployment_id": app.deployment_id,
                                   "bindings": len(app.bindings),
                                   "job_owner": "vworker", "stages": ["structure", "spacy_ner", "candidate_pairs"]}, request_id)
            else:
                self.respond(404, {"request_id": request_id, "code": "not_found", "message": "operation not found", "retryable": False}, request_id)

        def do_POST(self):
            request_id = str(uuid.uuid4())
            try:
                if self.path != "/v1/invoke":
                    raise ServiceFailure(404, "not_found", "operation not found")
                if app.draining or not app.ready:
                    raise ServiceFailure(503, "service_unavailable", "service is not ready", True)
                size_header = self.headers.get("Content-Length")
                if not size_header or not size_header.isdigit() or int(size_header) > MAX_BODY:
                    raise invalid("invalid or oversized invocation body")
                raw = self.rfile.read(int(size_header))
                try:
                    invocation = json.loads(raw)
                except (ValueError, UnicodeDecodeError) as error:
                    raise invalid("invalid invocation JSON") from error
                self.respond(200, app.invoke(self.headers, invocation), request_id)
            except ServiceFailure as error:
                self.respond(error.status, {"request_id": request_id, "code": error.code,
                                            "message": error.message, "retryable": error.retryable}, request_id)
            except Exception:
                self.respond(500, {"request_id": request_id, "code": "internal_error",
                                   "message": "unexpected service failure", "retryable": False}, request_id)

    return Handler

import dataclasses
import hashlib
import json
import tempfile
import threading
import unittest
from pathlib import Path
import urllib.request
from http.server import HTTPServer

from botocore.exceptions import ClientError

from vprose.service import Application, Binding, ServiceFailure, _handler, load_config
from test_engine import pattern_set


def document():
    text = "Tutash Express 1 LLC (USDOT 4005857) and Tutash Express Inc. (USDOT 3487141)."
    return {"schema_version": 1, "artifact_id": "sha256:test", "document_id": "document:test",
            "canonical_text": text, "pages": [{"page": 1, "start": 0, "end": len(text),
                                              "evidence_ref": "source#page=1"}]}


class MemoryS3:
    def __init__(self):
        self.objects = {}

    def get_object(self, *, Bucket, Key):
        if (Bucket, Key) not in self.objects:
            raise ClientError({"Error": {"Code": "NoSuchKey"}, "ResponseMetadata": {"HTTPStatusCode": 404}}, "GetObject")
        raw = self.objects[(Bucket, Key)]

        class Stream:
            def read(self, amount):
                return raw[:amount]

        return {"Body": Stream(), "ContentLength": len(raw)}

    def put_object(self, *, Bucket, Key, Body, ContentType, IfNoneMatch):
        if (Bucket, Key) in self.objects:
            raise ClientError({"Error": {"Code": "PreconditionFailed"}, "ResponseMetadata": {"HTTPStatusCode": 412}}, "PutObject")
        self.objects[(Bucket, Key)] = Body


class ServiceTests(unittest.TestCase):
    def setUp(self):
        class FakeSpacy:
            package, version = "en_core_web_sm", "3.8.0"

            def inspect_page(self, _text, _patterns):
                return []

        self.store = MemoryS3()
        self.scope_in = {"connection_id": "test", "store_id": "primary", "bucket": "docs", "prefix": "text"}
        self.scope_patterns = {"connection_id": "test", "store_id": "primary", "bucket": "docs", "prefix": "patterns"}
        self.scope_out = {"connection_id": "test", "store_id": "primary", "bucket": "docs", "prefix": "observations"}
        binding = Binding("local", {"visibility": "public"}, "document-text-v1", "prose-patterns-v1",
                          "prose-observations-v1", self.scope_in, self.scope_patterns,
                          self.scope_out, 1_000_000, 100_000, 1_000_000, "test-config")
        self.app = Application("deployment-1", "127.0.0.1:0", {"prose": binding}, {}, b"secret",
                               spacy_engine=FakeSpacy())
        self.app.clients["test"] = self.store
        self.headers = {"Authorization": "Bearer secret", "x-valle-principal-id": "operator",
                        "x-valle-space-id": "local", "x-valle-deployment-id": "deployment-1"}
        raw = json.dumps(document()).encode()
        self.store.objects[("docs", "text/source.json")] = raw
        self.source = {"store_id": "primary", "bucket": "docs", "object_key": "text/source.json",
                       "digest": {"algorithm": "sha256", "hex": hashlib.sha256(raw).hexdigest()},
                       "size_bytes": len(raw), "media_type": "application/json"}
        pattern_bytes = json.dumps(pattern_set()).encode()
        self.store.objects[("docs", "patterns/test.json")] = pattern_bytes
        self.pattern_source = {"store_id": "primary", "bucket": "docs", "object_key": "patterns/test.json",
                               "digest": {"algorithm": "sha256", "hex": hashlib.sha256(pattern_bytes).hexdigest()},
                               "size_bytes": len(pattern_bytes), "media_type": "application/json"}
        self.invocation = {"schema_version": 1, "job_id": "job-1", "idempotency_key": "idem-1",
                           "execution": {"execution_id": "exec-1", "trace_id": "trace-1",
                                         "scope": {"visibility": "public"}, "deadline_unix_ms": None},
                           "binding_id": "prose", "inputs": [
                               {"contract": "document-text-v1", "object": self.source},
                               {"contract": "prose-patterns-v1", "object": self.pattern_source},
                           ]}

    def test_commit_and_replay_are_stable(self):
        first = self.app.invoke(self.headers, self.invocation)
        second = self.app.invoke(self.headers, self.invocation)
        self.assertEqual(first, second)
        self.assertEqual(first["outputs"][0]["contract"], "prose-observations-v1")
        out = first["outputs"][0]["object"]
        manifest = json.loads(self.store.objects[("docs", out["object_key"])])
        self.assertEqual(manifest["source"], self.source)
        self.assertEqual(manifest["pattern_source"], self.pattern_source)
        self.assertEqual(manifest["proposals"], [])
        self.assertEqual({m["value"] for m in manifest["mentions"] if m["type"] == "USDOT"},
                         {"4005857", "3487141"})

    def test_same_idempotency_key_rejects_other_input(self):
        self.app.invoke(self.headers, self.invocation)
        raw = json.dumps({**document(), "document_id": "document:other"}).encode()
        self.store.objects[("docs", "text/other.json")] = raw
        other = {**self.source, "object_key": "text/other.json", "size_bytes": len(raw),
                 "digest": {"algorithm": "sha256", "hex": hashlib.sha256(raw).hexdigest()}}
        self.invocation["inputs"][0] = {"contract": "document-text-v1", "object": other}
        with self.assertRaisesRegex(ServiceFailure, "idempotency key"):
            self.app.invoke(self.headers, self.invocation)

    def test_same_key_rejects_changed_pattern_artifact(self):
        self.app.invoke(self.headers, self.invocation)
        changed = {**pattern_set(), "pattern_set_id": "test-v2"}
        raw = json.dumps(changed).encode()
        self.store.objects[("docs", "patterns/changed.json")] = raw
        other = {**self.pattern_source, "object_key": "patterns/changed.json",
                 "size_bytes": len(raw),
                 "digest": {"algorithm": "sha256", "hex": hashlib.sha256(raw).hexdigest()}}
        self.invocation["inputs"][1] = {"contract": "prose-patterns-v1", "object": other}
        with self.assertRaisesRegex(ServiceFailure, "idempotency key"):
            self.app.invoke(self.headers, self.invocation)

    def test_rejects_wrong_authority_before_read(self):
        bad_headers = {**self.headers, "x-valle-space-id": "someone-else"}
        with self.assertRaises(ServiceFailure) as raised:
            self.app.invoke(bad_headers, self.invocation)
        self.assertEqual(raised.exception.status, 403)

    def test_info_describes_service_and_deployment_for_the_vworker_handshake(self):
        server = HTTPServer(("127.0.0.1", 0), _handler(self.app))
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{server.server_port}/v1/info", timeout=5) as response:
                info = json.load(response)
            self.assertEqual(info["service_id"], "vprose")
            self.assertEqual(info["deployment_id"], "deployment-1")
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)

    def test_native_http_invocation_returns_only_object_refs(self):
        self.app.ready = True
        server = HTTPServer(("127.0.0.1", 0), _handler(self.app))
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            request = urllib.request.Request(
                f"http://127.0.0.1:{server.server_port}/v1/invoke",
                data=json.dumps(self.invocation).encode(), headers=self.headers,
                method="POST",
            )
            with urllib.request.urlopen(request, timeout=5) as response:
                result = json.load(response)
                self.assertEqual(response.status, 200)
                self.assertTrue(response.headers["x-request-id"])
            self.assertEqual(len(result["outputs"]), 1)
            self.assertEqual(result["outputs"][0]["contract"], "prose-observations-v1")
            self.assertNotIn("canonical_text", json.dumps(result))
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)

    def pinned(self):
        binding = dataclasses.replace(self.app.bindings["prose"], pinned_patterns=self.pattern_source,
                                      config_hash="test-config-pinned")
        self.app.bindings["prose"] = binding
        self.invocation["inputs"] = self.invocation["inputs"][:1]

    def test_pinned_pattern_set_is_read_verified_and_stamped(self):
        self.pinned()
        first = self.app.invoke(self.headers, self.invocation)
        self.assertEqual(first, self.app.invoke(self.headers, self.invocation))
        manifest = json.loads(self.store.objects[("docs", first["outputs"][0]["object"]["object_key"])])
        self.assertEqual(manifest["pattern_source"], self.pattern_source)
        self.assertEqual(manifest["pattern_input"], {"contract": "prose-patterns-v1", "pinned_by": "binding",
                                                     "digest": self.pattern_source["digest"]})
        self.assertEqual({m["value"] for m in manifest["mentions"] if m["type"] == "USDOT"},
                         {"4005857", "3487141"})

    def test_pinned_binding_refuses_a_caller_supplied_pattern_set(self):
        self.pinned()
        self.invocation["inputs"].append({"contract": "prose-patterns-v1", "object": self.pattern_source})
        with self.assertRaises(ServiceFailure) as raised:
            self.app.invoke(self.headers, self.invocation)
        self.assertEqual(raised.exception.status, 400)

    def test_pinned_pattern_bytes_are_verified_on_every_run(self):
        self.pinned()
        self.store.objects[("docs", "patterns/test.json")] = b'{"tampered": true}'
        with self.assertRaises(ServiceFailure) as raised:
            self.app.invoke(self.headers, self.invocation)
        self.assertEqual(raised.exception.code, "input_digest_mismatch")

    def test_unpinned_binding_still_requires_two_inputs(self):
        self.invocation["inputs"] = self.invocation["inputs"][:1]
        with self.assertRaises(ServiceFailure) as raised:
            self.app.invoke(self.headers, self.invocation)
        self.assertEqual(raised.exception.status, 400)

    def test_config_accepts_a_pin_only_inside_the_pattern_scope(self):
        config = json.loads((Path(__file__).parents[4] / "runners/vprose/config.json").read_text())
        binding = config["bindings"]["document-prose"]
        pin = {"store_id": "primary", "bucket": "valle-documents",
               "object_key": "prose-patterns/blobs/x.json",
               "digest": {"algorithm": "sha256", "hex": "a" * 64},
               "size_bytes": 100, "media_type": "application/json"}
        with tempfile.TemporaryDirectory() as directory:
            resources = Path(directory)
            (resources / "minio-primary.json").write_text(json.dumps({
                "schema_version": 1, "resource_id": "minio-primary", "kind": "minio",
                "endpoint": "http://127.0.0.1:9000", "region": "us-east-1",
                "access_key_id": "x", "secret_access_key": "y", "allow_http": True}))
            path = resources.parent / f"{resources.name}-config.json"
            try:
                binding["pinned_patterns"] = {"contract": "prose-patterns-v1", "object": pin}
                path.write_text(json.dumps(config))
                app = load_config(path, resources)
                self.assertEqual(app.bindings["document-prose"].pinned_patterns, pin)
                binding["pinned_patterns"]["object"] = {**pin, "object_key": "elsewhere/x.json"}
                path.write_text(json.dumps(config))
                with self.assertRaises(ValueError):
                    load_config(path, resources)
            finally:
                path.unlink(missing_ok=True)


if __name__ == "__main__":
    unittest.main()

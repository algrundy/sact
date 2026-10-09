import hashlib
import json
import threading
import unittest
import urllib.request
from http.server import HTTPServer

from botocore.exceptions import ClientError

from vprose.service import Application, Binding, ServiceFailure, _handler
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


if __name__ == "__main__":
    unittest.main()

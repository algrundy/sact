import importlib.util
import unittest

from vprose.patterns import validate_patterns


@unittest.skipUnless(importlib.util.find_spec("spacy") and importlib.util.find_spec("en_core_web_sm"),
                     "spaCy model is installed in the service image")
class SpacyEngineTests(unittest.TestCase):
    def test_model_and_pattern_spans_coexist(self):
        from vprose.spacy_engine import SpacyEngine

        engine = SpacyEngine("en_core_web_sm", "3.8.0")
        patterns = validate_patterns({
            "schema_version": 1, "pattern_set_id": "test-v1", "language": "en",
            "identifiers": [],
            "phrases": [{"id": "apple", "label": "ORG", "text": "Apple"}],
            "alias_markers": [], "ner_labels": ["ORG", "GPE"],
            "features": {"dates": False, "amounts": False, "citations": False,
                         "defined_terms": False},
        })
        text = "Apple opened an office in California."
        rows = engine.inspect_page(text, patterns)
        self.assertTrue(any(r["method"] == "spacy_pattern" and
                            text[r["start"]:r["end"]] == "Apple" for r in rows))
        self.assertTrue(any(r["method"] == "spacy_ner" for r in rows))
        self.assertTrue(all(text[r["start"]:r["end"]] for r in rows))

import unittest

from vprose.engine import analyze, validate_document
from vprose.patterns import pattern_digest, validate_patterns


def pattern_set() -> dict:
    return {
        "schema_version": 1, "pattern_set_id": "test-v1", "language": "en",
        "identifiers": [{"id": "usdot", "label": "USDOT", "prefixes": ["USDOT"],
                         "min_digits": 5, "max_digits": 9}],
        "phrases": [{"id": "tutash", "label": "ORG", "text": "Tutash Express"}],
        "alias_markers": ["d/b/a"], "ner_labels": ["ORG", "PERSON"],
        "features": {"dates": True, "amounts": True, "citations": False,
                     "defined_terms": True},
    }


def document(text: str) -> dict:
    return {
        "schema_version": 1, "artifact_id": "sha256:source", "document_id": "document:source",
        "canonical_text": text,
        "pages": [{"page": 1, "start": 0, "end": len(text), "evidence_ref": "source#page=1"}],
    }


class EngineTests(unittest.TestCase):
    def test_offsets_and_proposal_boundary(self):
        text = "258. Tutash Express 1 LLC (USDOT 4005857) and Tutash Express, Inc. (USDOT 3487141) appear together."
        output = analyze(document(text), patterns=pattern_set())
        for span in output["spans"]:
            self.assertEqual(text[span["start"]:span["end"]], span["text"])
            self.assertEqual(span["page"], 1)
        self.assertEqual({m["value"] for m in output["mentions"] if m["type"] == "USDOT"},
                         {"4005857", "3487141"})
        self.assertTrue(output["candidate_pairs"])
        self.assertEqual(output["candidate_pairs"][0]["meaning"], "mentioned_together_only")
        self.assertEqual(output["proposals"], [])
        self.assertEqual(output, analyze(document(text), patterns=pattern_set()))
        spans = {span["span_key"]: span for span in output["spans"]}
        for mention in output["mentions"]:
            self.assertIn(mention["span_key"], spans)
            self.assertIn(mention["context_span_key"], spans)
            context = spans[mention["context_span_key"]]
            exact = spans[mention["span_key"]]
            self.assertLessEqual(context["start"], exact["start"])
            self.assertGreaterEqual(context["end"], exact["end"])

    def test_page_map_must_cover_text(self):
        bad = document("First page. Second page.")
        bad["pages"][0]["end"] -= 1
        with self.assertRaisesRegex(ValueError, "cover"):
            validate_document(bad)

    def test_alias_and_coverage(self):
        output = analyze(document('Stevens Trucking Co. ("Stevens") filed a complaint.'),
                         patterns=pattern_set())
        self.assertEqual(len(output["aliases"]), 1)
        self.assertEqual(output["coverage"][0]["pages_processed"], [1])
        self.assertEqual(output["coverage"][0]["pages_skipped"], [])

    def test_pattern_set_controls_identifiers_and_rejects_unsafe_shapes(self):
        source = document("USDOT 4005857 is mentioned.")
        self.assertFalse(any(m["type"] == "USDOT" for m in analyze(source)["mentions"]))
        configured = analyze(source, patterns=pattern_set())
        self.assertEqual(configured["patterns_sha256"], pattern_digest(pattern_set()))
        self.assertTrue(any(m["type"] == "USDOT" for m in configured["mentions"]))
        unsafe = pattern_set()
        unsafe["phrases"][0]["regex"] = ".*"
        with self.assertRaisesRegex(ValueError, "phrase pattern"):
            validate_patterns(unsafe)

    def test_spacy_rows_retain_overlapping_pattern_and_model_spans(self):
        class FakeSpacy:
            package, version = "test-model", "1"

            def inspect_page(self, text, _patterns):
                start = text.index("Tutash Express")
                return [
                    {"start": start, "end": start + len("Tutash Express"),
                     "label": "ORG", "method": "spacy_pattern", "pattern_id": "tutash"},
                    {"start": start, "end": start + len("Tutash Express 1 LLC"),
                     "label": "ORG", "method": "spacy_ner", "pattern_id": None},
                ]

        result = analyze(document("Tutash Express 1 LLC filed a complaint."),
                         patterns=pattern_set(), spacy_engine=FakeSpacy())
        methods = {m["method"] for m in result["mentions"]}
        self.assertIn("spacy_pattern", methods)
        self.assertIn("spacy_ner", methods)
        self.assertEqual(result["coverage"][-1]["stage"], "spacy_ner")


if __name__ == "__main__":
    unittest.main()

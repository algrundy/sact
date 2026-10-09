"""Warm spaCy NER plus per-pattern-set overlapping phrase spans."""

from __future__ import annotations

from collections import OrderedDict

from .patterns import pattern_digest, validate_patterns

MAX_CACHED_RULERS = 8
MAX_PAGE_CHARS = 100_000


class SpacyEngine:
    def __init__(self, package: str = "en_core_web_sm", version: str = "3.8.0"):
        import spacy

        self.nlp = spacy.load(package)
        if "ner" not in self.nlp.pipe_names:
            raise ValueError("configured spaCy pipeline has no NER component")
        if self.nlp.meta.get("version") != version:
            raise ValueError("configured spaCy model version does not match the installed pipeline")
        self.package = package
        self.version = version
        self._rulers: OrderedDict[str, object] = OrderedDict()

    def _ruler(self, patterns: dict):
        from spacy.pipeline import SpanRuler

        digest = pattern_digest(patterns)
        if digest in self._rulers:
            self._rulers.move_to_end(digest)
            return self._rulers[digest]
        ruler = SpanRuler(
            self.nlp, name=f"vprose_{digest[:12]}", spans_key="vprose_patterns",
            annotate_ents=False, phrase_matcher_attr="LOWER", validate=True,
        )
        with self.nlp.select_pipes(disable=self.nlp.pipe_names):
            ruler.add_patterns([
                {"label": rule["label"], "pattern": rule["text"], "id": rule["id"]}
                for rule in patterns["phrases"]
            ])
        self._rulers[digest] = ruler
        if len(self._rulers) > MAX_CACHED_RULERS:
            self._rulers.popitem(last=False)
        return ruler

    def inspect_page(self, text: str, patterns: dict) -> list[dict]:
        validate_patterns(patterns)
        if len(text) > MAX_PAGE_CHARS:
            raise ValueError("page exceeds spaCy character limit; split upstream")
        doc = self.nlp(text)
        labels = set(patterns["ner_labels"])
        rows = []
        for span in doc.ents:
            if labels and span.label_ not in labels:
                continue
            rows.append({"start": span.start_char, "end": span.end_char,
                         "label": span.label_, "method": "spacy_ner", "pattern_id": None})
        if patterns["phrases"]:
            self._ruler(patterns)(doc)
            for span in doc.spans["vprose_patterns"]:
                rows.append({"start": span.start_char, "end": span.end_char,
                             "label": span.label_, "method": "spacy_pattern",
                             "pattern_id": span.id_})
        return sorted(rows, key=lambda row: (row["start"], row["end"], row["method"], row["label"]))

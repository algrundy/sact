"""Source-backed document observations. No observation is a factual conclusion.

Offsets are Unicode code-point indexes into extractor-owned ``canonical_text``.
Patterns are supplied as a separate versioned artifact, never embedded in code.
"""

from __future__ import annotations

import hashlib
import json
import re
import unicodedata
from typing import Any

from .patterns import empty_pattern_set, pattern_digest, validate_patterns

STAGE_VERSION = "rules-v2"
MAX_TEXT_CHARS = 2_000_000
MAX_PAGES = 2_000
MAX_OBSERVATIONS = 40_000
DATE = re.compile(r"\b(?:January|February|March|April|May|June|July|August|September|October|November|December)\s+\d{1,2},?\s+\d{4}\b|\b\d{4}-\d{2}-\d{2}\b", re.I)
AMOUNT = re.compile(r"(?<!\w)\$\s?\d[\d,]*(?:\.\d{1,2})?\b")
CITATION = re.compile(r"\b\d+\s+U\.S\.C\.\s*§?\s*\d+[A-Za-z0-9().-]*", re.I)
DEFINED_TERM = re.compile(r"(?P<surface>[A-Z][A-Za-z0-9&.,' -]{2,75}?)\s*\(\s*[“\"](?P<alias>[A-Za-z][A-Za-z0-9&.,' -]{1,34})[”\"]\s*\)")
NUMBERED_PARAGRAPH = re.compile(r"(?m)^\s*(\d{1,4})\.\s+")
SENTENCE_END = re.compile(r"[.!?](?:[”\"')\]]*)\s+")
ABBREVIATIONS = ("inc.", "llc.", "co.", "no.", "u.s.", "dr.", "mr.", "ms.", "v.")


def stable_key(kind: str, *parts: object) -> str:
    encoded = json.dumps(parts, ensure_ascii=False, separators=(",", ":"))
    return f"{kind}:{hashlib.sha256(encoded.encode('utf-8')).hexdigest()[:24]}"


def _required_string(value: Any, label: str) -> str:
    if not isinstance(value, str) or not value or len(value) > 256:
        raise ValueError(f"{label} must be a nonempty string of at most 256 characters")
    return value


def validate_document(document: dict[str, Any]) -> None:
    if not isinstance(document, dict) or document.get("schema_version") != 1:
        raise ValueError("unsupported document schema")
    _required_string(document.get("artifact_id"), "artifact_id")
    _required_string(document.get("document_id"), "document_id")
    text = document.get("canonical_text")
    if not isinstance(text, str) or not text or len(text) > MAX_TEXT_CHARS:
        raise ValueError("canonical_text is empty or exceeds its character limit")
    if text != unicodedata.normalize("NFC", text):
        raise ValueError("canonical_text must already be NFC-normalized by the extractor")
    pages = document.get("pages")
    if not isinstance(pages, list) or not 1 <= len(pages) <= MAX_PAGES:
        raise ValueError("pages is empty or exceeds its limit")
    cursor = 0
    for expected, page in enumerate(pages, 1):
        if not isinstance(page, dict) or set(page) != {"page", "start", "end", "evidence_ref"}:
            raise ValueError("invalid page map entry")
        if page["page"] != expected or type(page["start"]) is not int or type(page["end"]) is not int:
            raise ValueError("page map must have sequential pages and integer offsets")
        if page["start"] != cursor or not cursor < page["end"] <= len(text):
            raise ValueError("page map must partition canonical_text exactly")
        _required_string(page["evidence_ref"], "evidence_ref")
        cursor = page["end"]
    if cursor != len(text):
        raise ValueError("page map must cover all canonical_text")


def _span(identity: str, document_id: str, text: str, start: int, end: int,
          page: dict, kind: str, stage: str, stage_version: str,
          config_hash: str, patterns_hash: str) -> dict:
    if not page["start"] <= start < end <= page["end"]:
        raise ValueError("span crosses a source page boundary")
    return {
        "span_key": stable_key("span", identity, start, end, kind, stage, stage_version),
        "document_id": document_id, "start": start, "end": end, "text": text[start:end],
        "page": page["page"], "evidence_ref": page["evidence_ref"], "kind": kind,
        "stage": stage, "stage_version": stage_version, "config_hash": config_hash,
        "patterns_sha256": patterns_hash,
    }


def _sentences(text: str, page: dict):
    start, end = page["start"], page["end"]
    for match in SENTENCE_END.finditer(text, start, end):
        boundary = match.end()
        if boundary >= end:
            break
        before = text[max(start, match.start() - 12):match.start() + 1].lower()
        if any(before.endswith(abbrev) for abbrev in ABBREVIATIONS):
            continue
        if not text[boundary].isupper() and not text[boundary].isdigit():
            continue
        if text[start:boundary].strip():
            yield start, boundary
        start = boundary
    if text[start:end].strip():
        yield start, end


def _identifier_regex(rule: dict) -> re.Pattern:
    prefixes = "|".join(re.escape(prefix) for prefix in sorted(rule["prefixes"], key=len, reverse=True))
    return re.compile(rf"\b(?:{prefixes})\s*(?:#|No\.?|number)?\s*(\d{{{rule['min_digits']},{rule['max_digits']}}})\b", re.I)


def _alias_regex(markers: list[str]) -> re.Pattern | None:
    if not markers:
        return None
    names = "|".join(re.escape(marker) for marker in sorted(markers, key=len, reverse=True))
    return re.compile(rf"(?P<surface>[A-Z][A-Za-z0-9&.,' -]{{2,90}}?)\s+(?:{names})\s+(?P<alias>[A-Z][A-Za-z0-9&.,' -]{{2,80}})", re.I)


def analyze(document: dict[str, Any], *, patterns: dict | None = None,
            spacy_engine: Any = None, config_hash: str = STAGE_VERSION) -> dict[str, Any]:
    validate_document(document)
    patterns = validate_patterns(patterns if patterns is not None else empty_pattern_set())
    _required_string(config_hash, "config_hash")
    patterns_hash = pattern_digest(patterns)
    text, doc_id = document["canonical_text"], document["document_id"]
    identity = f"{doc_id}:{document['artifact_id']}:{patterns_hash}"
    spans: list[dict] = []
    mentions: list[dict] = []
    aliases: list[dict] = []
    pairs: list[dict] = []
    span_keys: set[str] = set()
    mention_keys: set[str] = set()
    regexes = [(rule, _identifier_regex(rule)) for rule in patterns["identifiers"]]
    alias_regex = _alias_regex(patterns["alias_markers"])

    def insert_span(start: int, end: int, page: dict, kind: str, stage: str) -> dict:
        version = spacy_engine.version if stage == "spacy_ner" else STAGE_VERSION
        span = _span(identity, doc_id, text, start, end, page, kind, stage,
                     version, config_hash, patterns_hash)
        if span["span_key"] not in span_keys:
            if len(spans) >= MAX_OBSERVATIONS:
                raise ValueError("span limit exceeded")
            span_keys.add(span["span_key"])
            spans.append(span)
        return span

    def add(start: int, end: int, page: dict, label: str, method: str,
            value: str | None = None, rule_id: str | None = None) -> dict:
        stage = "spacy_ner" if method.startswith("spacy_") else "structure"
        span = insert_span(start, end, page, f"mention:{label}", stage)
        context_start = max(page["start"], start - 140)
        context_end = min(page["end"], end + 140)
        while context_start > page["start"] and not text[context_start - 1].isspace():
            context_start -= 1
        while context_end < page["end"] and not text[context_end].isspace():
            context_end += 1
        context = insert_span(context_start, context_end, page, "review_context", stage)
        mention = {
            "mention_key": stable_key("mention", identity, start, end, label, method, rule_id),
            "document_id": doc_id, "span_key": span["span_key"],
            "context_span_key": context["span_key"], "type": label,
            "value": value if value is not None else span["text"],
            "method": method, "rule_id": rule_id,
            "stage": stage,
            "stage_version": spacy_engine.version if stage == "spacy_ner" else STAGE_VERSION,
            "config_hash": config_hash,
            "patterns_sha256": patterns_hash,
        }
        if mention["mention_key"] not in mention_keys:
            mention_keys.add(mention["mention_key"])
            mentions.append(mention)
        return mention

    for page in document["pages"]:
        base = page["start"]
        page_text = text[base:page["end"]]
        page_mentions: list[tuple[dict, int, int]] = []
        for rule, regex in regexes:
            for match in regex.finditer(page_text):
                start, end = base + match.start(), base + match.end()
                mention = add(start, end, page, rule["label"], "identifier_pattern",
                              match.group(1), rule["id"])
                page_mentions.append((mention, start, end))
        for feature, label, regex in (("dates", "DATE", DATE), ("amounts", "AMOUNT", AMOUNT),
                                      ("citations", "CITATION", CITATION)):
            if patterns["features"][feature]:
                for match in regex.finditer(page_text):
                    add(base + match.start(), base + match.end(), page, label, "structural_rule")
        alias_patterns = []
        if patterns["features"]["defined_terms"]:
            alias_patterns.append((DEFINED_TERM, "defined_term_candidate"))
        if alias_regex:
            alias_patterns.append((alias_regex, "alias_marker_candidate"))
        for regex, relation in alias_patterns:
            for match in regex.finditer(page_text):
                alias_value = match.group("alias")
                if len(alias_value.split()) > 5 or any(word in alias_value.lower() for word in (" is ", " at ", " and ")):
                    continue
                surface_start, surface_end = base + match.start("surface"), base + match.end("surface")
                alias_start, alias_end = base + match.start("alias"), base + match.end("alias")
                surface = add(surface_start, surface_end, page, "NAME", "structural_rule")
                alias = add(alias_start, alias_end, page, "ALIAS", "structural_rule")
                page_mentions.append((surface, surface_start, surface_end))
                aliases.append({
                    "alias_key": stable_key("alias", surface["mention_key"], alias["mention_key"], relation),
                    "surface_mention_key": surface["mention_key"],
                    "alias_mention_key": alias["mention_key"], "relation": relation,
                    "document_id": doc_id, "stage": "structure", "stage_version": STAGE_VERSION,
                    "config_hash": config_hash, "patterns_sha256": patterns_hash,
                })
        if spacy_engine is not None:
            for row in spacy_engine.inspect_page(page_text, patterns):
                start, end = base + row["start"], base + row["end"]
                mention = add(start, end, page, row["label"], row["method"],
                              rule_id=row["pattern_id"])
                if row["label"] not in {"DATE", "TIME", "MONEY", "PERCENT", "CARDINAL", "ORDINAL", "QUANTITY"}:
                    page_mentions.append((mention, start, end))
        # Keep all observations for review, but use one representative per
        # text span for co-mentions so model + pattern overlap does not make
        # duplicate edges. An identifier pattern wins over a model guess.
        priority = {"identifier_pattern": 0, "spacy_pattern": 1,
                    "spacy_ner": 2, "structural_rule": 3}
        representatives: dict[tuple[int, int], tuple[dict, int, int]] = {}
        for mention, start, end in page_mentions:
            key = (start, end)
            previous = representatives.get(key)
            if previous is None or priority.get(mention["method"], 99) < priority.get(previous[0]["method"], 99):
                representatives[key] = (mention, start, end)
        page_mentions = list(representatives.values())
        for start, end in _sentences(text, page):
            included = [(m, s, e) for m, s, e in page_mentions if start <= s and e <= end]
            if len(included) < 2:
                continue
            sentence = insert_span(start, end, page, "sentence", "candidate_pairs")
            for index, (left, left_start, left_end) in enumerate(included):
                for right, right_start, right_end in included[index + 1:]:
                    if not (left_end <= right_start or right_end <= left_start):
                        continue
                    if len(pairs) >= MAX_OBSERVATIONS:
                        raise ValueError("candidate pair limit exceeded")
                    first, second = sorted(((left_start, left), (right_start, right)), key=lambda x: x[0])
                    pairs.append({
                        "pair_key": stable_key("pair", first[1]["mention_key"], second[1]["mention_key"], sentence["span_key"]),
                        "mention_a": first[1]["mention_key"], "mention_b": second[1]["mention_key"],
                        "sentence_span_key": sentence["span_key"], "method": "sentence_co_mention",
                        "meaning": "mentioned_together_only", "document_id": doc_id,
                        "stage": "candidate_pairs", "stage_version": STAGE_VERSION,
                        "config_hash": config_hash, "patterns_sha256": patterns_hash,
                    })
        for match in NUMBERED_PARAGRAPH.finditer(page_text):
            start = base + match.start(1)
            insert_span(start, start + len(match.group(1)), page, "paragraph_number", "structure")

    spans.sort(key=lambda span: (span["start"], span["end"], span["kind"]))
    span_start = {span["span_key"]: span["start"] for span in spans}
    mentions.sort(key=lambda mention: (span_start[mention["span_key"]], mention["method"], mention["type"]))
    stages = ["structure", "candidate_pairs"] + (["spacy_ner"] if spacy_engine is not None else [])
    version_for = lambda name: spacy_engine.version if name == "spacy_ner" else STAGE_VERSION
    return {
        "schema_version": 1, "document_id": doc_id, "artifact_id": document["artifact_id"],
        "canonical_text_sha256": hashlib.sha256(text.encode("utf-8")).hexdigest(),
        "pattern_set_id": patterns["pattern_set_id"], "patterns_sha256": patterns_hash,
        "model": ({"package": spacy_engine.package, "version": spacy_engine.version}
                  if spacy_engine is not None else None),
        "offset_unit": "unicode_codepoint",
        "stages": [{"name": name, "version": version_for(name), "config_hash": config_hash,
                    "patterns_sha256": patterns_hash} for name in stages],
        "spans": spans, "mentions": mentions, "aliases": aliases,
        "candidate_pairs": pairs, "proposals": [],
        "coverage": [{"stage": name, "version": version_for(name), "config_hash": config_hash,
                      "patterns_sha256": patterns_hash,
                      "pages_processed": [page["page"] for page in document["pages"]],
                      "pages_skipped": [], "state": "processed"} for name in stages],
    }

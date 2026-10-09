"""Bounded data-only pattern sets, supplied as immutable input artifacts.

No caller-supplied Python regular expressions or spaCy token operators are
accepted. Phrase patterns and identifier prefixes cover the first use case
without permitting arbitrary, potentially expensive pattern programs.
"""

from __future__ import annotations

import hashlib
import json
import re
import unicodedata
from typing import Any

IDENTIFIER = re.compile(r"^[A-Za-z][A-Za-z0-9._-]{0,63}$")
LABEL = re.compile(r"^[A-Z][A-Z0-9_]{1,31}$")
MAX_PHRASES = 500
MAX_IDENTIFIERS = 40


def empty_pattern_set() -> dict:
    return {"schema_version": 1, "pattern_set_id": "empty", "language": "en",
            "identifiers": [], "phrases": [], "alias_markers": [], "ner_labels": [],
            "features": {"dates": False, "amounts": False, "citations": False,
                         "defined_terms": False}}


def validate_patterns(value: Any) -> dict:
    if not isinstance(value, dict) or set(value) != {
        "schema_version", "pattern_set_id", "language", "identifiers", "phrases",
        "alias_markers", "ner_labels", "features",
    } or value["schema_version"] != 1:
        raise ValueError("invalid prose pattern-set schema")
    if not isinstance(value["pattern_set_id"], str) or not IDENTIFIER.fullmatch(value["pattern_set_id"]):
        raise ValueError("invalid pattern_set_id")
    if value["language"] != "en":
        raise ValueError("this build supports English pattern sets only")
    features = value["features"]
    if not isinstance(features, dict) or set(features) != {"dates", "amounts", "citations", "defined_terms"}:
        raise ValueError("invalid feature switches")
    if any(type(enabled) is not bool for enabled in features.values()):
        raise ValueError("feature switches must be booleans")
    identifiers = value["identifiers"]
    if not isinstance(identifiers, list) or len(identifiers) > MAX_IDENTIFIERS:
        raise ValueError("too many identifier patterns")
    ids: set[str] = set()
    for rule in identifiers:
        if not isinstance(rule, dict) or set(rule) != {"id", "label", "prefixes", "min_digits", "max_digits"}:
            raise ValueError("invalid identifier pattern")
        if not isinstance(rule["id"], str) or not IDENTIFIER.fullmatch(rule["id"]) or rule["id"] in ids:
            raise ValueError("invalid or duplicate pattern id")
        ids.add(rule["id"])
        if not isinstance(rule["label"], str) or not LABEL.fullmatch(rule["label"]):
            raise ValueError("invalid identifier label")
        if (type(rule["min_digits"]) is not int or type(rule["max_digits"]) is not int
                or not 2 <= rule["min_digits"] <= rule["max_digits"] <= 20):
            raise ValueError("invalid identifier digit range")
        prefixes = rule["prefixes"]
        if not isinstance(prefixes, list) or not 1 <= len(prefixes) <= 8:
            raise ValueError("invalid identifier prefixes")
        for prefix in prefixes:
            if not isinstance(prefix, str) or not re.fullmatch(r"[A-Za-z][A-Za-z0-9 .-]{0,31}", prefix):
                raise ValueError("invalid identifier prefix")
    phrases = value["phrases"]
    if not isinstance(phrases, list) or len(phrases) > MAX_PHRASES:
        raise ValueError("too many phrase patterns")
    for rule in phrases:
        if not isinstance(rule, dict) or set(rule) != {"id", "label", "text"}:
            raise ValueError("invalid phrase pattern")
        if not isinstance(rule["id"], str) or not IDENTIFIER.fullmatch(rule["id"]) or rule["id"] in ids:
            raise ValueError("invalid or duplicate pattern id")
        ids.add(rule["id"])
        if not isinstance(rule["label"], str) or not LABEL.fullmatch(rule["label"]):
            raise ValueError("invalid phrase label")
        text = rule["text"]
        if (not isinstance(text, str) or not 2 <= len(text) <= 160 or text != text.strip()
                or text != unicodedata.normalize("NFC", text)
                or any(ord(char) < 32 for char in text)):
            raise ValueError("invalid phrase text")
    markers = value["alias_markers"]
    if not isinstance(markers, list) or len(markers) > 12:
        raise ValueError("invalid alias markers")
    for marker in markers:
        if not isinstance(marker, str) or not re.fullmatch(r"[A-Za-z/. -]{2,20}", marker):
            raise ValueError("invalid alias marker")
    if len(set(markers)) != len(markers):
        raise ValueError("duplicate alias marker")
    labels = value["ner_labels"]
    if not isinstance(labels, list) or len(labels) > 32:
        raise ValueError("invalid NER label filter")
    if any(not isinstance(label, str) or not LABEL.fullmatch(label) for label in labels):
        raise ValueError("invalid NER label")
    if len(set(labels)) != len(labels):
        raise ValueError("duplicate NER label")
    return value


def pattern_digest(value: dict) -> str:
    validate_patterns(value)
    raw = json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()
    return hashlib.sha256(raw).hexdigest()

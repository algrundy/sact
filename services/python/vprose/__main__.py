"""Vprose's local analysis and resident service entry point."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from .engine import analyze
from .pdf_demo import from_pdf
from .patterns import empty_pattern_set, validate_patterns


def main() -> None:
    parser = argparse.ArgumentParser(prog="vprose")
    actions = parser.add_subparsers(dest="action", required=True)
    local = actions.add_parser("analyze", help="analyze a document-text-v1 JSON object")
    local.add_argument("input", type=Path)
    local.add_argument("--output", type=Path, required=True)
    demo = actions.add_parser("demo-pdf", help="local bridge using pdftotext; not a service input")
    demo.add_argument("pdf", type=Path)
    demo.add_argument("--output", type=Path, required=True)
    demo.add_argument("--text-output", type=Path)
    for action in (local, demo):
        action.add_argument("--patterns", type=Path, help="versioned prose-patterns-v1 JSON")
        action.add_argument("--spacy-model", help="installed model package, e.g. en_core_web_sm")
    check = actions.add_parser("check-config")
    check.add_argument("--config", type=Path, required=True)
    check.add_argument("--resources", type=Path, required=True)
    serve = actions.add_parser("serve")
    serve.add_argument("--config", type=Path, default=Path("/run/valle/config/service.json"))
    serve.add_argument("--resources", type=Path, default=Path("/run/valle/resources"))
    args = parser.parse_args()
    if args.action in {"check-config", "serve"}:
        from .service import load_config, serve as run_service
        app = load_config(args.config, args.resources)
        if args.action == "check-config":
            from .spacy_engine import SpacyEngine
            SpacyEngine(app.model_package, app.model_version)
            print(json.dumps({"service_id": "vprose", "bindings": sorted(app.bindings)}, indent=2))
        else:
            run_service(app)
        return
    document = from_pdf(args.pdf) if args.action == "demo-pdf" else json.loads(args.input.read_text())
    patterns = validate_patterns(json.loads(args.patterns.read_text())) if args.patterns else empty_pattern_set()
    if args.spacy_model:
        from .spacy_engine import SpacyEngine
        spacy_engine = SpacyEngine(args.spacy_model)
    else:
        spacy_engine = None
    if args.action == "demo-pdf" and args.text_output:
        args.text_output.write_text(json.dumps(document, ensure_ascii=False, indent=2))
    result = analyze(document, patterns=patterns, spacy_engine=spacy_engine)
    with args.output.open("x") as output:
        json.dump(result, output, ensure_ascii=False, indent=2)
        output.write("\n")
    print(json.dumps({"document_id": result["document_id"], "pages": len(document["pages"]),
                      "mentions": len(result["mentions"]), "aliases": len(result["aliases"]),
                      "co_mentions": len(result["candidate_pairs"]), "proposals": 0,
                      "output": str(args.output)}), file=sys.stderr)


if __name__ == "__main__":
    main()

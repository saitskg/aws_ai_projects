"""Evaluate the configured Jev model against explicit routing labels; uses the live API."""

import json
import os
import time
from collections import Counter
from pathlib import Path
from types import SimpleNamespace

import httpx
from dotenv import load_dotenv

from mcp_app.analytics import AnalysisRequest
from mcp_app.service import RetailService

ROOT = Path(__file__).resolve().parents[1]


def main():
    load_dotenv(ROOT / ".env")
    settings = SimpleNamespace(
        typesafe_key=os.environ["TYPESAFE_API_KEY"],
        jev_model=os.environ.get("JEV_MODEL", "jev-1.13.0"),
    )
    cases = json.loads((ROOT / "evals/routing_cases.json").read_text())
    rows, confusion = [], Counter()
    with httpx.Client() as http:
        service = RetailService(settings, None, None, http)
        for case in cases:
            started = time.monotonic()
            predicted, confidence = service.classify(AnalysisRequest(**case["request"]))
            passed = predicted == case["expected"]
            confusion[f"{case['expected']} -> {predicted}"] += 1
            rows.append(
                {
                    "id": case["id"],
                    "expected": case["expected"],
                    "predicted": predicted,
                    "confidence": confidence,
                    "passed": passed,
                    "latency_ms": round((time.monotonic() - started) * 1000),
                }
            )
    report = {
        "model": settings.jev_model,
        "accuracy": sum(row["passed"] for row in rows) / len(rows),
        "confusion": dict(confusion),
        "cases": rows,
    }
    folder = ROOT / "evals/results"
    folder.mkdir(exist_ok=True)
    (folder / "routing.json").write_text(json.dumps(report, indent=2) + "\n")
    print(f"Routing accuracy: {report['accuracy']:.1%}; inspect evals/results/routing.json")
    if not all(row["passed"] for row in rows):
        raise SystemExit(1)


if __name__ == "__main__":
    main()

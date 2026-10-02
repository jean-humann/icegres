#!/usr/bin/env python3
"""Recompute the retained ABBA evidence without importing benchmark code."""
import hashlib
import json
import math
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ABBA = ROOT / "benchmarks" / "abba"


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main():
    checksums = json.loads((ABBA / "SHA256SUMS.json").read_text())
    for name, expected in checksums.items():
        assert digest(ABBA / name) == expected, name
    manifest = json.loads((ABBA / "comparison-manifest.json").read_text())
    runs = {}
    audit = {"hash_verified_files": len(checksums), "runs": {}, "pairs": []}
    for label in manifest["order"]:
        run = json.loads((ABBA / f"{label}.json").read_text())
        role = label.split("-")[0]
        assert run["complete"] is True and run["correctness"] is True
        assert run["errors"] == 0 and run["error_details"] == []
        assert run["binary_sha256"] == manifest[role]["sha256"]
        assert run["workload"]["fixture_version"] == 2
        assert run["workload"]["transactions"] == 300
        progress = json.loads((ABBA / Path(run["progress_path"]).name).read_text())
        assert progress["phase"] == "complete"
        recomputed = {}
        for name, samples in run["samples_ms"].items():
            assert len(samples) >= 100
            assert all(type(x) in (int, float) and math.isfinite(x) and x >= 0 for x in samples)
            ordered = sorted(samples)
            measured = {"n": len(samples), "max": max(samples)}
            for quantile in (50, 95, 99):
                index = math.ceil(len(ordered) * quantile / 100) - 1
                measured[f"p{quantile}"] = round(ordered[index], 4)
            assert measured == run["metrics"][name], (label, name)
            assert progress["samples_ms"][name] == samples
            assert progress["completed_samples"][name] == len(samples)
            recomputed[name] = measured
        duration = run["duration_seconds"]
        assert math.isfinite(duration) and duration > 0
        for name, count in (
            ("transactions_per_second", len(run["samples_ms"]["transaction_ms"])),
            ("operations_per_second", sum(len(values) for key, values in run["samples_ms"].items()
                                          if key != "freshness_ms")),
        ):
            computed = count / duration
            assert math.isclose(computed, run["metrics"][name]["value"], rel_tol=1e-12)
            recomputed[name] = {"value": computed}
        runs[label] = run
        audit["runs"][label] = {
            "artifact_sha256": digest(ABBA / f"{label}.json"),
            "duration_seconds": duration,
            "complete_correct_error_free": True,
            "cleanup_checkpoint": progress["phase"],
            "recomputed": recomputed,
            "reported_rss_peak_mb": run["metrics"]["rss_peak_mb"]["value"],
        }
    for number in (1, 2):
        baseline, candidate = runs[f"baseline-{number}"], runs[f"candidate-{number}"]
        assert baseline["workload"] == candidate["workload"]
        assert baseline["environment"] == candidate["environment"]
        changes = {}
        for name, before in baseline["metrics"].items():
            after = candidate["metrics"][name]
            if "n" in before:
                changes[name] = {key: (after[key] / before[key] - 1) * 100
                                 for key in ("p50", "p95", "p99", "max")}
                assert all(after[key] <= before[key] * 1.2 for key in ("p50", "p95", "p99"))
            else:
                changes[name] = {"value": (after["value"] / before["value"] - 1) * 100}
                if name == "rss_peak_mb":
                    assert after["value"] <= before["value"] * 1.25
                else:
                    assert after["value"] >= before["value"] * 0.9
        assert (ABBA / f"pair-{number}.gate.log").read_text().strip() == "METRICS: PASS"
        audit["pairs"].append({"pair": number, "gate": "PASS", "candidate_change_percent": changes})
    audit["limits"] = [
        "RSS is reported, not independently reconstructed; no raw RSS time series was retained.",
        "Percentiles are computed separately per run; samples are not pooled.",
        "These local synchronous runs do not establish Lakebase parity or production capacity.",
    ]
    print(json.dumps(audit, indent=2))


if __name__ == "__main__":
    main()

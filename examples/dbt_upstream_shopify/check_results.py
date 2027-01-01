"""Verify the model and data test counts from an upstream dbt build."""

import json
import sys
from collections import Counter
from pathlib import Path

package, result_path = sys.argv[1:]
package_counts = {"shopify": (103, 104), "stripe": (63, 48)}
if package not in package_counts:
    raise SystemExit(f"Unknown package {package!r}. Choose one of {', '.join(package_counts)}.")
model_count, test_count = package_counts[package]
results = json.loads(Path(result_path).read_text())["results"]
counts = Counter()
for result in results:
    kind, source_package, _ = result["unique_id"].split(".", 2)
    if kind in {"model", "test"}:
        counts[kind, source_package, result["status"]] += 1

expected = {
    ("model", package, "success"): model_count,
    ("test", package, "pass"): test_count,
}
if counts != expected:
    raise SystemExit(f"Expected {expected}, got {dict(counts)}")
print(f"{package}: {model_count}/{model_count} models built, {test_count}/{test_count} data tests passed")

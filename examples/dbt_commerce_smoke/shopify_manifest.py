"""Write a transform-enabled copy beside the demo's original manifest."""

import json
import os
import sys
from pathlib import Path

project = Path(__file__).resolve().parent
demo = Path(os.environ["DEMO_WORK_DIR"]).parent
manifest = json.loads((demo / "store-manifest.json").read_bytes())
manifest["dbt_packages_repo"] = str(project.parent)
manifest["dbt_python"] = sys.executable
shopify = next(c for c in manifest["connectors"] if c["name"] == "shopify")
shopify["transform"] = {
    "dbt_package": project.name,
    "analytics_database_filename": Path(os.environ["DBT_TARGET_DUCKDB"]).name,
    "raw_attach_alias": "raw_shopify",
    "use_compiled_dag": True,
}
(demo / "shopify-manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")

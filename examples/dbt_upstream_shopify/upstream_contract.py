"""Generate and verify docs/upstream-dbt-contract.json, the machine-readable upstream dbt contract.

--verify-static  check the committed contract against the repository files alone.
--verify         also check it against the built reporting databases named by
                 SHOPIFY_DUCKDB, STRIPE_DUCKDB and KLAVIYO_DUCKDB.
--update         rewrite the contract from those databases.
"""

import argparse
import ast
import json
import os
import re
import sys
from pathlib import Path

SCHEMA = "archway.upstream-dbt-contract/1"
ROOT = Path(__file__).resolve().parent
REPO = ROOT.parents[1]
CONTRACT_PATH = REPO / "docs" / "upstream-dbt-contract.json"
MATRIX_PATH = REPO / "docs" / "compatibility-matrix.json"
PROJECT_DIRS = {"shopify": ROOT, "stripe": ROOT / "stripe", "klaviyo": ROOT / "klaviyo"}
HISTORY_MODES = ("snapshot_merge", "scd2_history", "append_only", "immutable_events")
DELETION_MODES = (
    "_fivetran_deleted",
    "soft_delete_column",
    "window_replace",
    "replace_by_parent",
    "append_only_no_deletes",
    "retained_absent_rows",
)
GUIDE = "docs/shopify-guide.md"
ERD_DOC = "docs/fivetran-erd-packs.md"
MATRIX_DOC = "docs/compatibility-matrix.json"
README = "examples/dbt_upstream_shopify/README.md"

# Views whose provider rows carry their own cancelled, archived or void marker.
# A view derived from one of these does not project the marker, so it keeps its parent's rows.
SOFT_DELETE_COLUMNS = {
    ("shopify", "order"): "cancelled_at",
    ("shopify", "product"): "status",
    ("stripe", "invoice"): "status",
    ("stripe", "subscription_history"): "status",
    ("stripe", "credit_note"): "status",
    ("klaviyo", "campaign"): "archived",
    ("klaviyo", "flow"): "archived",
}
# Views over feeds that only ever add rows.
IMMUTABLE_EVENT_VIEWS = {("klaviyo", "event")}
# A view may be empty only with a reason registered here.
INTENTIONALLY_EMPTY = {}

SHOPIFY_SCOPE_BASIS = f"{GUIDE}#authorize-the-shopify-app"
ENDPOINT_BASIS = "Derived from the endpoints the native pack reads. Check the name in the provider's key settings."
PERMISSIONS = {
    "shopify": [
        ("read_orders", "Orders, lines, shipping, transactions, refunds and their children", SHOPIFY_SCOPE_BASIS),
        ("read_all_orders", "Order history older than 60 days, in addition to read_orders", SHOPIFY_SCOPE_BASIS),
        ("read_customers", "Customers", SHOPIFY_SCOPE_BASIS),
        ("read_products", "Products, variants and collections", SHOPIFY_SCOPE_BASIS),
        ("read_inventory", "Inventory items and levels", SHOPIFY_SCOPE_BASIS),
        ("read_locations", "Locations", SHOPIFY_SCOPE_BASIS),
        ("read_checkouts", "Abandoned checkouts, with permission to manage abandoned checkouts", SHOPIFY_SCOPE_BASIS),
    ],
    "stripe": [
        (f"read {resource}", f"GET /v1/{resource}", ENDPOINT_BASIS)
        for resource in (
            "balance_transactions", "charges", "credit_notes", "customers", "disputes", "invoices",
            "payment_intents", "payouts", "prices", "products", "refunds", "subscriptions",
        )
    ],
    "klaviyo": [
        (f"{resource}:read", f"GET /api/{resource}", ENDPOINT_BASIS)
        for resource in ("campaigns", "events", "flows", "lists", "metrics", "profiles", "segments")
    ],
}

NO_STREAM = "The native {provider} pack has no stream or view for this table."
FALLBACK_IMPACT = (
    "The package builds without this table, through its missing-table fallback or a disabled model. "
    "Fields that come from this table are NULL, zero or absent downstream."
)
DISABLED_REASON = (
    "The tested configuration disables this source, and the native {provider} pack has no stream or view for it."
)
DISABLED_IMPACT = "None in the tested contract. Enabling the source needs a table the pack does not provide."
PAYMENTS_REASON = (
    "Shopify Payments table in the Fivetran connector schema. The native shopify pack has no "
    "Shopify Payments stream, and the tested package defines no source for it."
)
PAYMENTS_IMPACT = (
    "No upstream model reads it. `archway-data migrate --assess` lists it under blocking_gaps when the "
    "Fivetran export enables it. The stripe pack covers Stripe payouts and balance transactions only."
)
# Tables in the Fivetran connector schema that the upstream package never reads.
CONNECTOR_ONLY_TABLES = {"shopify": ("balance_transaction", "payout"), "stripe": (), "klaviyo": ()}
UNSUPPORTED_NOTES = {
    ("shopify", "metafield"): (
        "The native shopify pack does not extract metafields.",
        "stg_shopify__metafield builds with zero rows, so the six shopify__*_metafields models add no metafield columns.",
    ),
    ("stripe", "subscription"): (
        "The pack exposes subscriptions as subscription_history only.",
        "None in the tested contract, which sets stripe__using_subscription_history: true.",
    ),
}
# The upstream contract must always disclose these.
REQUIRED_UNSUPPORTED = {"shopify": ("balance_transaction", "metafield", "payout"), "stripe": (), "klaviyo": ()}

CURATED_DIFFERENCES = {
    "shopify": [
        (
            "Order edits",
            "Fivetran resyncs the mutable order and order_line rows on updated_at.",
            "Units added by an order edit are part of order_line.quantity and are booked on the original sale "
            "date. Shopify SalesAgreement records and their happenedAt timestamps are not modeled.",
            GUIDE,
        ),
        (
            "Abandoned checkouts",
            "ABANDONED_CHECKOUT includes abandoned_checkout_url.",
            "The view needs read_checkouts and permission to manage abandoned checkouts. It omits the resume "
            "URL, which Shopify returns only with access to all four protected customer fields.",
            GUIDE,
        ),
        (
            "Locations",
            "LOCATION syncs with the connector's granted scopes.",
            "The locations stream needs the separate read_locations scope.",
            GUIDE,
        ),
        (
            "REST models only",
            "The package can read the GraphQL connector schema with shopify_api: graphql.",
            "The tested contract sets shopify_api: rest. The shopify_gql__* models and their sources stay disabled.",
            README,
        ),
    ],
    "stripe": [
        (
            "Subscription history",
            "SUBSCRIPTION_HISTORY holds every version Fivetran transferred, including versions from before a migration.",
            "subscription_history is the latest observation of each subscription. The scd2_history profile keeps "
            "versions of customers and subscriptions from its first sync onward and cannot recreate earlier ones.",
            ERD_DOC,
        ),
        (
            "Balance transaction lookback",
            "BALANCE_TRANSACTION rows are updated whenever Fivetran sees a change.",
            "Each sync revisits balance transactions created in the last 90 days. A status change more than "
            "90 days after creation needs a full resync.",
            MATRIX_DOC,
        ),
        (
            "Test mode rows",
            "The package filters on livemode with its default stripe__using_livemode: true.",
            "The pack extracts Boolean livemode for charges and subscriptions, so the unmodified filter "
            "excludes test charges.",
            README,
        ),
        (
            "Credit notes",
            "The package builds credit note models only with stripe__using_credit_notes: true.",
            "The credit_note view is populated, but the tested contract keeps the package default, so no "
            "upstream model reads it.",
            README,
        ),
    ],
    "klaviyo": [
        (
            "Views beyond the package",
            "The package reads campaign, event, flow, metric and person.",
            "campaign_message, campaign_audience, list and segment are extra views. No upstream model reads them.",
            MATRIX_DOC,
        ),
    ],
}


def fail(message):
    raise SystemExit(f"upstream contract: {message}")


def yaml_scalar(text):
    text = text.split(" #")[0].strip()
    if len(text) > 1 and text[0] == text[-1] and text[0] in "'\"":
        return text[1:-1]
    return {"true": True, "false": False}.get(text, text)


def read_package_pins(path):
    """Read the `- package:` entries and sha1_hash of a packages.yml or package-lock.yml."""
    pins, sha1 = [], None
    for line in path.read_text().splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or stripped == "packages:":
            continue
        key, _, value = stripped.removeprefix("- ").partition(":")
        if stripped.startswith("- "):
            pins.append({})
        if key == "sha1_hash":
            sha1 = yaml_scalar(value)
        elif pins and value.strip():
            pins[-1][key.strip()] = str(yaml_scalar(value))
        else:
            fail(f"cannot read {path}: {line!r}")
    return pins, sha1


def read_project_vars(path):
    """Read the scalar entries of the top-level vars block of a dbt_project.yml."""
    found, inside = {}, False
    for line in path.read_text().splitlines():
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        if not line.startswith(" "):
            inside = line.strip() == "vars:"
            continue
        if inside:
            key, separator, value = line.strip().partition(":")
            if not separator or not value.strip():
                fail(f"cannot read vars in {path}: {line!r}")
            found[key] = yaml_scalar(value)
    return found


def read_tested_counts():
    tree = ast.parse((ROOT / "check_results.py").read_text())
    for node in tree.body:
        if isinstance(node, ast.Assign) and getattr(node.targets[0], "id", "") == "package_counts":
            return ast.literal_eval(node.value)
    fail("check_results.py no longer defines package_counts")


def matrix_pack(matrix, provider):
    return next(pack for pack in matrix["packs"] if pack["provider"] == provider)


def relation_semantics(provider, matrix):
    """Map every compatibility view to its history and deletion behavior in the compatibility matrix."""
    pack = matrix_pack(matrix, provider)
    by_view = {table["compat_view"]: table for table in pack["tables"]}
    semantics = {}
    for view, table in by_view.items():
        origin = by_view[table["derived_from"]] if table["derived_from"] else table
        origin_view = origin["compat_view"]
        entry = {
            "native_table": origin["table"],
            "derived_from": table["derived_from"],
            "history_semantics": "snapshot_merge",
            "scd2_available": origin["history_mode"] == "scd2_available",
            "deletion_note": origin["delete_semantics"],
            "refresh": origin["refresh"],
            "view_columns": sorted(column["name"] for column in table["view_columns"]),
        }
        if origin["write_disposition"] != "merge" or origin["history_mode"] not in ("current_state_only", "scd2_available"):
            fail(f"{provider}.{view} has a lifecycle this contract does not classify: {origin['write_disposition']}, {origin['history_mode']}")
        if (provider, origin_view) in IMMUTABLE_EVENT_VIEWS:
            entry["history_semantics"] = "immutable_events"
            entry["deletion_semantics"] = "append_only_no_deletes"
        elif (provider, view) in SOFT_DELETE_COLUMNS:
            entry["deletion_semantics"] = "soft_delete_column"
            entry["soft_delete_column"] = SOFT_DELETE_COLUMNS[provider, view]
        elif origin["refresh"].startswith("Replace the "):
            entry["deletion_semantics"] = "replace_by_parent"
        else:
            entry["deletion_semantics"] = "retained_absent_rows"
        semantics[view] = entry
    return semantics


def flag_entry(name, value, set_by):
    state = {True: "enabled", False: "disabled"}.get(value, "set")
    return {"name": name, "set_by": set_by, "state": state, "value": value}


def static_package(provider, matrix):
    """Build every part of a package entry that the repository files determine."""
    project = PROJECT_DIRS[provider]
    requested, _ = read_package_pins(project / "packages.yml")
    locked, sha1 = read_package_pins(project / "package-lock.yml")
    name = f"fivetran/{provider}"
    pin = next((entry for entry in locked if entry.get("package") == name), None)
    if pin is None or requested != [{"package": name, "version": pin["version"]}]:
        fail(f"{project.name}/packages.yml and package-lock.yml disagree on {name}: {requested} vs {pin}")
    project_vars = read_project_vars(project / "dbt_project.yml")
    models, tests = read_tested_counts()[provider]
    pack = matrix_pack(matrix, provider)
    differences = [
        {
            "topic": deviation["anti_pattern"],
            "fivetran": deviation["fivetran_behavior"],
            "archway": deviation["archway_improvement"],
            "evidence": MATRIX_DOC,
        }
        for deviation in pack["accepted_deviations"]
    ] + [
        {"topic": topic, "fivetran": fivetran, "archway": archway, "evidence": evidence}
        for topic, fivetran, archway, evidence in CURATED_DIFFERENCES[provider]
    ]
    return {
        "provider": provider,
        "package": {
            "name": name,
            "version": pin["version"],
            "lock_sha1": sha1,
            "dependencies": sorted(
                ({"name": entry["package"], "version": entry["version"]} for entry in locked if entry is not pin),
                key=lambda entry: entry["name"],
            ),
        },
        "dbt_project": project.relative_to(REPO).as_posix(),
        "fivetran_schema": project_vars[f"{provider}_schema"],
        "tested_models": models,
        "tested_data_tests": tests,
        "tested_cycles": [1, 2],
        "required_feature_flags": [
            flag_entry(flag, value, "dbt_project.yml") for flag, value in sorted(project_vars.items())
        ],
        "required_provider_permissions": [
            {"permission": permission, "required_for": required_for, "basis": basis}
            for permission, required_for, basis in sorted(PERMISSIONS[provider])
        ],
        "known_semantic_differences": sorted(differences, key=lambda entry: entry["topic"]),
    }


def package_default_flags(package_dir, project_vars):
    """Read the default of every Boolean `*using*` switch the installed package models test."""
    pattern = re.compile(r"var\(\s*['\"](\w*using\w*)['\"]\s*,\s*(\w+)\s*\)")
    switches = {"true": True, "false": False}
    defaults = {}
    for folder in ("models", "macros"):
        for path in sorted((package_dir / folder).rglob("*.sql")):
            for flag, default in pattern.findall(path.read_text()):
                defaults.setdefault(flag, set()).add(switches.get(default.lower()))
    # A switch with a non-Boolean default, such as none, has no enabled or disabled state to record.
    defaults = {flag: values for flag, values in defaults.items() if None not in values}
    mixed = sorted(flag for flag, values in defaults.items() if len(values) > 1)
    if mixed:
        fail(f"{package_dir.name} models disagree on the default of {mixed}")
    return [
        flag_entry(flag, next(iter(values)), "package_default")
        for flag, values in sorted(defaults.items())
        if flag not in project_vars
    ]


def read_relations(db, schema, semantics, provider):
    rows = db.execute(
        """
        select table_name, column_name, data_type, is_nullable = 'YES'
        from information_schema.columns
        where table_schema = ?
        order by table_name, column_name
        """,
        [schema],
    ).fetchall()
    kinds = dict(
        db.execute(
            "select table_name, table_type from information_schema.tables where table_schema = ?", [schema]
        ).fetchall()
    )
    columns = {}
    for table, column, data_type, nullable in rows:
        columns.setdefault(table, []).append({"name": column, "type": data_type, "nullable": nullable})
    relations = []
    for name in sorted(kinds):
        known = semantics.get(name)
        if known is None:
            fail(f"{schema}.{name} is missing from {MATRIX_DOC}")
        populated = db.execute(f'select exists (select 1 from "{schema}"."{name}")').fetchone()[0]
        relation = {
            "name": name,
            "relation_type": "view" if kinds[name] == "VIEW" else "table",
            "status": "populated" if populated else "intentionally_empty",
            "columns": columns[name],
            **{key: value for key, value in known.items() if key != "view_columns"},
        }
        if not populated:
            reason = INTENTIONALLY_EMPTY.get((provider, name))
            if reason is None:
                fail(f"unexpected empty relation {schema}.{name}")
            relation["empty_reason"] = reason
        relations.append(relation)
    return relations


def unsupported_tables(provider, manifest, provided):
    """List the upstream tables the pack does not provide, each with a reason and an impact."""
    enabled = {source["name"] for source in manifest["sources"].values() if source["package_name"] == provider}
    disabled = {
        node["name"]
        for nodes in manifest["disabled"].values()
        for node in nodes
        if node["resource_type"] == "source" and node["package_name"] == provider
    }
    entries = []
    for name in sorted((enabled | disabled | set(CONNECTOR_ONLY_TABLES[provider])) - provided):
        if name in CONNECTOR_ONLY_TABLES[provider]:
            if name in enabled | disabled:
                fail(f"{provider}.{name} is now a package source. Remove it from CONNECTOR_ONLY_TABLES.")
            origin, package_source, note = "fivetran_connector_schema", "not_defined", (PAYMENTS_REASON, PAYMENTS_IMPACT)
        elif name in enabled:
            origin, package_source = "dbt_package_source", "enabled"
            note = (NO_STREAM.format(provider=provider), FALLBACK_IMPACT)
        else:
            origin, package_source = "dbt_package_source", "disabled"
            note = (DISABLED_REASON.format(provider=provider), DISABLED_IMPACT)
        reason, impact = UNSUPPORTED_NOTES.get((provider, name), note)
        entries.append(
            {"name": name, "origin": origin, "package_source": package_source, "reason": reason, "impact": impact}
        )
    return entries, enabled


def installed_version(package_dir):
    match = re.search(r"^version:\s*['\"]?([\w.]+)", (package_dir / "dbt_project.yml").read_text(), re.MULTILINE)
    return match.group(1) if match else None


def live_package(provider, matrix):
    """Build a full package entry from the built reporting database and its dbt project."""
    import duckdb

    package = static_package(provider, matrix)
    project = PROJECT_DIRS[provider]
    package_dir = project / "dbt_packages" / provider
    manifest_path = project / "target" / "manifest.json"
    env_name = f"{provider.upper()}_DUCKDB"
    database = os.environ.get(env_name)
    if not database or not Path(database).is_file():
        fail(f"{env_name} must name the built {provider} reporting database")
    if not manifest_path.is_file() or not package_dir.is_dir():
        fail(f"run dbt deps and dbt build in {package['dbt_project']} first")
    if installed_version(package_dir) != package["package"]["version"]:
        fail(f"installed {package['package']['name']} is {installed_version(package_dir)}, locked {package['package']['version']}")
    with duckdb.connect(database, read_only=True) as db:
        relations = read_relations(db, package["fivetran_schema"], relation_semantics(provider, matrix), provider)
    provided = {relation["name"] for relation in relations}
    unsupported, enabled_sources = unsupported_tables(provider, json.loads(manifest_path.read_text()), provided)
    for relation in relations:
        relation["package_source"] = "enabled" if relation["name"] in enabled_sources else "not_defined"
    project_vars = read_project_vars(project / "dbt_project.yml")
    package["required_feature_flags"] = sorted(
        package["required_feature_flags"] + package_default_flags(package_dir, project_vars),
        key=lambda flag: flag["name"],
    )
    package["relations"] = relations
    package["unsupported_fivetran_tables"] = unsupported
    return package


def load_matrix():
    return json.loads(MATRIX_PATH.read_text())


def build_contract():
    matrix = load_matrix()
    return {
        "schema": SCHEMA,
        "generated_by": "examples/dbt_upstream_shopify/upstream_contract.py --update",
        "global_semantic_differences": matrix["global_deviations"],
        "packages": [live_package(provider, matrix) for provider in sorted(PROJECT_DIRS)],
    }


def render(contract):
    return json.dumps(contract, indent=2, sort_keys=True) + "\n"


PACKAGE_KEYS = {
    "provider", "package", "dbt_project", "fivetran_schema", "tested_models", "tested_data_tests",
    "tested_cycles", "required_feature_flags", "required_provider_permissions", "relations",
    "unsupported_fivetran_tables", "known_semantic_differences",
}
RELATION_KEYS = {
    "name", "relation_type", "status", "columns", "history_semantics", "deletion_semantics",
    "native_table", "derived_from", "scd2_available", "deletion_note", "refresh", "package_source",
}
UNSUPPORTED_KEYS = {"name", "origin", "package_source", "reason", "impact"}


def is_sorted(entries, key="name"):
    names = [entry[key] for entry in entries]
    return names == sorted(set(names))


def structure_errors(contract):
    """Check the shape of a contract without reading anything else."""
    errors = []
    if contract.get("schema") != SCHEMA:
        return [f"schema is {contract.get('schema')!r}, expected {SCHEMA!r}"]
    if set(contract) != {"schema", "generated_by", "global_semantic_differences", "packages"}:
        errors.append(f"unexpected top-level keys {sorted(contract)}")
    packages = contract.get("packages", [])
    if [package.get("provider") for package in packages] != sorted(PROJECT_DIRS):
        return errors + [f"packages must be exactly {sorted(PROJECT_DIRS)}"]
    for package in packages:
        where = package["provider"]
        if set(package) != PACKAGE_KEYS:
            errors.append(f"{where}: keys differ by {sorted(set(package) ^ PACKAGE_KEYS)}")
            continue
        if not is_sorted(package["relations"]) or not package["relations"]:
            errors.append(f"{where}: relations must be a non-empty list sorted by unique name")
        for relation in package["relations"]:
            label = f"{where}.{relation.get('name')}"
            optional = {"empty_reason", "soft_delete_column"}
            if set(relation) - optional != RELATION_KEYS:
                errors.append(f"{label}: keys differ by {sorted((set(relation) - optional) ^ RELATION_KEYS)}")
                continue
            columns = relation["columns"]
            names = {column.get("name") for column in columns}
            if not columns or not is_sorted(columns):
                errors.append(f"{label}: columns must be a non-empty list sorted by unique name")
            for column in columns:
                if set(column) != {"name", "type", "nullable"} or not column["type"] or not isinstance(column["nullable"], bool):
                    errors.append(f"{label}: malformed column {column}")
            if relation["status"] not in ("populated", "intentionally_empty"):
                errors.append(f"{label}: unknown status {relation['status']!r}")
            if (relation["status"] == "intentionally_empty") != bool(relation.get("empty_reason")):
                errors.append(f"{label}: empty_reason is required for, and only for, intentionally_empty")
            if relation["history_semantics"] not in HISTORY_MODES:
                errors.append(f"{label}: unknown history_semantics {relation['history_semantics']!r}")
            if relation["deletion_semantics"] not in DELETION_MODES:
                errors.append(f"{label}: unknown deletion_semantics {relation['deletion_semantics']!r}")
            if (relation["history_semantics"] == "scd2_history") != ("_fivetran_start" in names):
                errors.append(f"{label}: scd2_history must match the presence of _fivetran_start")
            if (relation["deletion_semantics"] == "_fivetran_deleted") != ("_fivetran_deleted" in names):
                errors.append(f"{label}: deletion_semantics must match the presence of _fivetran_deleted")
            if (relation["deletion_semantics"] == "soft_delete_column") != ("soft_delete_column" in relation):
                errors.append(f"{label}: soft_delete_column is required for, and only for, that deletion mode")
            if relation.get("soft_delete_column", next(iter(names), None)) not in names:
                errors.append(f"{label}: soft_delete_column {relation['soft_delete_column']!r} is not a column")
        unsupported = package["unsupported_fivetran_tables"]
        if not is_sorted(unsupported):
            errors.append(f"{where}: unsupported_fivetran_tables must be sorted by unique name")
        for entry in unsupported:
            if set(entry) != UNSUPPORTED_KEYS or not entry["reason"] or not entry["impact"]:
                errors.append(f"{where}: unsupported table {entry.get('name')} needs a reason and an impact")
        listed = {entry["name"] for entry in unsupported}
        for name in REQUIRED_UNSUPPORTED[where]:
            if name not in listed:
                errors.append(f"{where}: missing unsupported-table entry {name}")
        for name in sorted(listed & {relation["name"] for relation in package["relations"]}):
            errors.append(f"{where}: {name} is listed as both provided and unsupported")
        for flag in package["required_feature_flags"]:
            if set(flag) != {"name", "set_by", "state", "value"} or flag["state"] not in ("enabled", "disabled", "set"):
                errors.append(f"{where}: malformed feature flag {flag}")
        if not package["required_provider_permissions"] or not package["known_semantic_differences"]:
            errors.append(f"{where}: permissions and known semantic differences must not be empty")
    return errors


def static_errors(contract, matrix=None):
    """Check a contract against packages.yml, package-lock.yml, dbt_project.yml, check_results.py and the matrix."""
    errors = structure_errors(contract)
    if errors:
        return errors
    matrix = matrix or load_matrix()
    if contract["global_semantic_differences"] != matrix["global_deviations"]:
        errors.append(f"global_semantic_differences drifted from {MATRIX_DOC}")
    guide = (REPO / GUIDE).read_text()
    for package in contract["packages"]:
        provider = package["provider"]
        expected = static_package(provider, matrix)
        if package["package"]["version"] != expected["package"]["version"]:
            errors.append(
                f"{provider}: version drift, contract has {package['package']['version']}, "
                f"package-lock.yml has {expected['package']['version']}"
            )
        project_flags = [flag for flag in package["required_feature_flags"] if flag["set_by"] == "dbt_project.yml"]
        if project_flags != expected["required_feature_flags"]:
            errors.append(f"{provider}: required_feature_flags drifted from dbt_project.yml vars")
        for key in sorted(set(expected) - {"required_feature_flags", "provider"}):
            if package[key] != expected[key] and not (key == "package" and errors):
                errors.append(f"{provider}: {key} drifted, expected {json.dumps(expected[key], sort_keys=True)[:200]}")
        for difference in package["known_semantic_differences"]:
            if not (REPO / difference["evidence"]).is_file():
                errors.append(f"{provider}: evidence file {difference['evidence']} is missing")
        if provider == "shopify":
            for permission in package["required_provider_permissions"]:
                if f"`{permission['permission']}`" not in guide:
                    errors.append(f"shopify: scope {permission['permission']} is not documented in {GUIDE}")
        semantics = relation_semantics(provider, matrix)
        relations = {relation["name"]: relation for relation in package["relations"]}
        for name in sorted(set(semantics) - set(relations)):
            errors.append(f"{provider}: missing view {name}, which {MATRIX_DOC} lists")
        for name in sorted(set(relations) - set(semantics)):
            errors.append(f"{provider}: view {name} is not in {MATRIX_DOC}")
        for name in sorted(set(relations) & set(semantics)):
            relation, known = relations[name], semantics[name]
            names = [column["name"] for column in relation["columns"]]
            if names != known["view_columns"]:
                errors.append(
                    f"{provider}.{name}: column drift against {MATRIX_DOC}, "
                    f"differing {sorted(set(names) ^ set(known['view_columns']))}"
                )
            for key in sorted(set(known) - {"view_columns"}):
                if relation.get(key) != known[key]:
                    errors.append(f"{provider}.{name}: {key} drifted, expected {known[key]!r}")
            if "soft_delete_column" in relation and "soft_delete_column" not in known:
                errors.append(f"{provider}.{name}: soft_delete_column is not expected")
    return errors


def package_drift(committed, live):
    """Compare one committed package entry with the entry built from the live database."""
    provider = committed["provider"]
    errors = []
    if committed["package"] != live["package"]:
        errors.append(f"{provider}: version drift, contract has {committed['package']}, lockfile has {live['package']}")
    committed_relations = {relation["name"]: relation for relation in committed["relations"]}
    live_relations = {relation["name"]: relation for relation in live["relations"]}
    for name in sorted(set(committed_relations) - set(live_relations)):
        errors.append(f"{provider}: missing view {committed['fivetran_schema']}.{name}")
    for name in sorted(set(live_relations) - set(committed_relations)):
        errors.append(f"{provider}: view {live['fivetran_schema']}.{name} is not in the contract")
    for name in sorted(set(committed_relations) & set(live_relations)):
        old, new = committed_relations[name], live_relations[name]
        label = f"{provider}.{name}"
        old_columns = {column["name"]: column for column in old["columns"]}
        new_columns = {column["name"]: column for column in new["columns"]}
        for column in sorted(set(old_columns) - set(new_columns)):
            errors.append(f"{label}: missing column {column}")
        for column in sorted(set(new_columns) - set(old_columns)):
            errors.append(f"{label}: column {column} is not in the contract")
        for column in sorted(set(old_columns) & set(new_columns)):
            for key in ("type", "nullable"):
                if old_columns[column][key] != new_columns[column][key]:
                    errors.append(
                        f"{label}.{column}: {key} drift, contract has {old_columns[column][key]!r}, "
                        f"database has {new_columns[column][key]!r}"
                    )
        if old["status"] != new["status"]:
            errors.append(f"{label}: contract says {old['status']}, database says {new['status']}")
        for key in sorted((set(old) | set(new)) - {"columns", "status"}):
            if old.get(key) != new.get(key):
                errors.append(f"{label}: {key} drift, contract has {old.get(key)!r}, expected {new.get(key)!r}")
    committed_unsupported = {entry["name"]: entry for entry in committed["unsupported_fivetran_tables"]}
    for entry in live["unsupported_fivetran_tables"]:
        if entry["name"] not in committed_unsupported:
            errors.append(f"{provider}: missing unsupported-table entry {entry['name']}")
        elif entry != committed_unsupported[entry["name"]]:
            errors.append(f"{provider}: unsupported-table entry {entry['name']} drifted")
    for name in sorted(set(committed_unsupported) - {entry["name"] for entry in live["unsupported_fivetran_tables"]}):
        errors.append(f"{provider}: unsupported-table entry {name} is stale")
    for key in sorted(set(live) - {"package", "relations", "unsupported_fivetran_tables"}):
        if committed.get(key) != live[key]:
            errors.append(f"{provider}: {key} drift")
    return errors


def read_contract(path=CONTRACT_PATH):
    if not path.is_file():
        fail(f"{path} is missing. Run --update.")
    return json.loads(path.read_text())


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--verify", action="store_true")
    mode.add_argument("--verify-static", action="store_true")
    mode.add_argument("--update", action="store_true")
    args = parser.parse_args(argv)
    if args.update:
        contract = build_contract()
        errors = static_errors(contract)
        if not errors:
            CONTRACT_PATH.write_text(render(contract))
            print(f"wrote {CONTRACT_PATH.relative_to(REPO)}")
    else:
        contract = read_contract()
        errors = static_errors(contract)
        if CONTRACT_PATH.read_text() != render(contract):
            errors.append("the contract is not in canonical form. Run --update.")
        if args.verify and not errors:
            live = build_contract()
            for committed, built in zip(contract["packages"], live["packages"], strict=True):
                errors += package_drift(committed, built)
        if not errors:
            for package in contract["packages"]:
                print(
                    f"{package['package']['name']} {package['package']['version']}: "
                    f"{len(package['relations'])} relations, "
                    f"{len(package['unsupported_fivetran_tables'])} unsupported tables "
                    f"{'match the databases' if args.verify else 'pass static checks'}"
                )
    for error in errors:
        print(f"upstream contract: {error}", file=sys.stderr)
    return 1 if errors else 0


if __name__ == "__main__":
    raise SystemExit(main())

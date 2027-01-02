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
INSTALLED_PACKAGE_DIRS = {provider: folder / "dbt_packages" / provider for provider, folder in PROJECT_DIRS.items()}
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
PROBES = "crates/archway-data-ops/src/probes.rs"
SHOPIFY_PACK = "crates/archway-data-rest/src/erd_generator/shopify.rs"
STRIPE_PACK = "crates/archway-data-rest/src/erd_generator/stripe_recharge.rs"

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

SHOPIFY_DOCS = "https://shopify.dev/docs/api"
# (permission, kind, required_for, basis path under SHOPIFY_DOCS, alternatives Shopify also accepts)
SHOPIFY_PERMISSIONS = [
    (
        "read_orders", "access_scope",
        "Orders, lines, shipping, transactions, refunds and their children, and abandoned checkouts",
        "usage/access-scopes", (),
    ),
    ("read_all_orders", "access_scope", "Order history older than 60 days, in addition to read_orders", "usage/access-scopes", ()),
    ("read_customers", "access_scope", "Customers", "usage/access-scopes", ()),
    ("read_products", "access_scope", "Products, variants and collections", "usage/access-scopes", ()),
    ("read_inventory", "access_scope", "Inventory items and levels", "usage/access-scopes", ()),
    (
        "read_locations", "access_scope",
        "Locations. Shopify accepts read_locations or read_markets_home.",
        "admin-graphql/{version}/queries/locations", ("read_markets_home",),
    ),
    (
        "manage_abandoned_checkouts", "user_permission",
        "Abandoned checkouts, in addition to the read_orders access scope. "
        "It is a Shopify user permission, not an app access scope.",
        "admin-graphql/{version}/queries/abandonedCheckouts", (),
    ),
]
STRIPE_AUTH = "STRIPE_API_KEY (standard secret key or restricted API key rk_* with Read access)"
STRIPE_BASIS = (
    "Resource names follow https://docs.stripe.com/keys/permissions-reference. A restricted API key needs "
    "Read access to each resource. A standard secret key needs nothing further. These are restricted API key "
    "resources, not Stripe Apps permissions. The endpoints are read from the native pack."
)
# The restricted API key resource that grants each endpoint the stripe pack reads.
# Every endpoint in STRIPE_PACK must appear here.
STRIPE_ENDPOINT_RESOURCES = {
    "/v1/balance_transactions": "Balance",
    "/v1/charges": "Charges and Refunds",
    "/v1/credit_notes": "Credit Notes",
    "/v1/customers": "Customers",
    "/v1/disputes": "Disputes",
    "/v1/invoices": "Invoices",
    "/v1/invoices/{invoice_id}/lines": "Invoices",
    "/v1/payment_intents": "Payment Intents",
    "/v1/payouts": "Payouts",
    "/v1/prices": "Prices",
    "/v1/products": "Products",
    "/v1/refunds": "Charges and Refunds",
    "/v1/subscription_items": "Subscriptions",
    "/v1/subscriptions": "Subscriptions",
}
KLAVIYO_AUTH = "KLAVIYO_PRIVATE_KEY (private API key with read access to each scope)"
KLAVIYO_BASIS = "Derived from the endpoints the native pack reads. Check the name in the Klaviyo API key settings."
KLAVIYO_SCOPES = ("campaigns", "events", "flows", "lists", "metrics", "profiles", "segments")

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
            "For upstream fivetran/shopify compatibility, order_line keeps quantity (with current_quantity exposed "
            "separately). Archway also models immutable Shopify SalesAgreement records (order_sales_agreement and "
            "order_sale) with happened_at timestamps so fct_shopify_financial_events books order sales and order "
            "edits on their agreement happened_at date without shifting closed periods, while refunds book on "
            "refund processed_at.",
            GUIDE,
        ),
        (
            "Abandoned checkouts",
            "ABANDONED_CHECKOUT includes abandoned_checkout_url.",
            "The view needs the read_orders scope and the manage_abandoned_checkouts user permission. It omits "
            "the resume URL, which Shopify returns only with access to all four protected customer fields.",
            GUIDE,
        ),
        (
            "Locations",
            "LOCATION syncs with the connector's granted scopes.",
            "The locations stream needs read_locations or read_markets_home.",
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
            "Each default sync revisits the last 90 days of balance transactions. The window automatically "
            "extends to the oldest pending balance transaction, up to 3,650 days before the newest loaded "
            "transaction. Older pending settlements require a full refresh.",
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
            "The credit_note view is populated. The package models default the switch to false and its source "
            "YAML defaults it to true, so the tested contract defines the source and no upstream model reads it.",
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


class ContractError(Exception):
    """An expected failure. The command line reports it on stderr without a traceback."""


def fail(message):
    raise ContractError(message)


def shown(path):
    """Name a file by its repository path, or by its own path outside the repository."""
    path = Path(path)
    return path.relative_to(REPO).as_posix() if path.is_relative_to(REPO) else str(path)


def read_text(path):
    try:
        return Path(path).read_text()
    except (OSError, UnicodeDecodeError) as error:
        fail(f"cannot read {shown(path)}: {getattr(error, 'strerror', None) or type(error).__name__}")


def parse_json(text, path):
    try:
        return json.loads(text)
    except ValueError as error:
        fail(f"{shown(path)} is not valid JSON: {error}")


def yaml_text(text):
    """Return one whole YAML scalar as text, without its quotes or its trailing comment."""
    text = text.strip()
    if text[:1] in ("'", '"'):
        close = text.find(text[0], 1)
        rest = text[close + 1:].strip()
        if close < 0 or (rest and not rest.startswith("#")):
            fail(f"cannot read the YAML scalar {text!r}")
        return text[1:close]
    return re.split(r"(?:^|\s)#", text, maxsplit=1)[0].strip()


def yaml_scalar(text):
    value = yaml_text(text)
    if text.strip()[:1] in ("'", '"'):
        return value
    return {"true": True, "false": False}.get(value, value)


def read_package_pins(path):
    """Read the `- package:` entries and sha1_hash of a packages.yml or package-lock.yml."""
    pins, sha1 = [], None
    for line in read_text(path).splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or stripped == "packages:":
            continue
        key, _, value = stripped.removeprefix("- ").partition(":")
        if stripped.startswith("- "):
            pins.append({})
        if key == "sha1_hash":
            sha1 = yaml_text(value)
        elif pins and value.strip():
            pins[-1][key.strip()] = yaml_text(value)
        else:
            fail(f"cannot read {shown(path)}: {line!r}")
    return pins, sha1


def read_project_vars(path):
    """Read the scalar entries of the top-level vars block of a dbt_project.yml."""
    found, inside = {}, False
    for line in read_text(path).splitlines():
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        if not line.startswith(" "):
            inside = line.strip() == "vars:"
            continue
        if inside:
            key, separator, value = line.strip().partition(":")
            if not separator or not value.strip():
                fail(f"cannot read vars in {shown(path)}: {line!r}")
            found[key] = yaml_scalar(value)
    return found


def read_tested_counts():
    try:
        tree = ast.parse(read_text(ROOT / "check_results.py"))
    except SyntaxError as error:
        fail(f"cannot parse check_results.py: {error.msg} at line {error.lineno}")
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


def shopify_api_version():
    match = re.search(r'const PATH: &str = "/admin/api/([0-9-]+)/graphql\.json";', read_text(REPO / SHOPIFY_PACK))
    if not match:
        fail(f"cannot find the Shopify API version in {SHOPIFY_PACK}")
    return match.group(1)


def stripe_read_endpoints():
    """List every path the stripe pack reads, from the stream definitions in STRIPE_PACK."""
    source = read_text(REPO / STRIPE_PACK)
    start = source.find("fn stripe_with_lookback(")
    if start < 0:
        start = source.find("pub(super) fn stripe() -> ErdBlueprint {")
    end = source.find("\n}\n", start)
    if start < 0 or end < 0 or 'format!("/v1/{name}")' not in source:
        fail(f"cannot find the Stripe streams in {STRIPE_PACK}")
    body = source[start:end]
    paths = [f"/v1/{name}" for name in re.findall(r'\bstripe_(?:list|created)\(\s*"(\w+)"', body)]
    paths += re.findall(r'\bstream\(\s*"\w+",\s*"([^"]+)"', body)
    registered = re.search(r'bearer\("STRIPE_API_KEY"\),\s*vec!\[([^\]]*)\]', body)
    if not registered or len(re.findall(r"\w+", registered.group(1))) != len(set(paths)) or len(set(paths)) != len(paths):
        fail(f"cannot match every Stripe stream in {STRIPE_PACK} to its path, found {sorted(paths)}")
    return sorted(paths)


def provider_permissions(provider):
    """State how the native pack authenticates and what the provider must grant it."""
    if provider == "shopify":
        version = shopify_api_version()
        scopes = []
        for permission, kind, required_for, basis, alternatives in SHOPIFY_PERMISSIONS:
            scope = {
                "permission": permission,
                "kind": kind,
                "required_for": required_for,
                "basis": f"{SHOPIFY_DOCS}/{basis.format(version=version)}",
            }
            if alternatives:
                scope["alternatives"] = sorted(alternatives)
            scopes.append(scope)
        return {
            "auth_mechanism": "SHOPIFY_ACCESS_TOKEN (Admin API access token with the access scopes below)",
            "api_version": version,
            "scopes": sorted(scopes, key=lambda scope: scope["permission"]),
        }
    if provider == "stripe":
        endpoints = stripe_read_endpoints()
        unmapped = sorted(set(endpoints) ^ set(STRIPE_ENDPOINT_RESOURCES))
        if unmapped:
            fail(f"STRIPE_ENDPOINT_RESOURCES and {STRIPE_PACK} disagree on {unmapped}")
        return {
            "auth_mechanism": STRIPE_AUTH,
            "restricted_key_read_resources": sorted(set(STRIPE_ENDPOINT_RESOURCES.values())),
            "read_endpoints": endpoints,
            "read_endpoint_resources": {path: STRIPE_ENDPOINT_RESOURCES[path] for path in endpoints},
            "basis": STRIPE_BASIS,
        }
    return {
        "auth_mechanism": KLAVIYO_AUTH,
        "scopes": [
            {
                "permission": f"{resource}:read",
                "kind": "api_key_scope",
                "required_for": f"GET /api/{resource}",
                "basis": KLAVIYO_BASIS,
            }
            for resource in KLAVIYO_SCOPES
        ],
    }


def rust_tokens(source):
    """Tokenize Rust source into (kind, value) pairs, skipping comments and preserving string/char boundaries."""
    tokens = []
    i = 0
    n = len(source)
    block_depth = 0
    while i < n:
        if block_depth > 0:
            if source.startswith("/*", i):
                block_depth += 1
                i += 2
            elif source.startswith("*/", i):
                block_depth -= 1
                i += 2
            else:
                i += 1
            continue
        ch = source[i]
        if ch.isspace():
            i += 1
            continue
        if source.startswith("//", i):
            nl = source.find("\n", i + 2)
            i = n if nl == -1 else nl + 1
            continue
        if source.startswith("/*", i):
            block_depth = 1
            i += 2
            continue
        prev_ident = i > 0 and (source[i - 1].isalnum() or source[i - 1] == "_")
        # Raw strings: r"...", r#"..."#, br#"..."#, cr#"..."#
        if not prev_ident:
            raw_prefix = 0
            if source.startswith(("br", "cr"), i):
                raw_prefix = 2
            elif ch == "r":
                raw_prefix = 1
            if raw_prefix:
                j = i + raw_prefix
                hashes = 0
                while j < n and source[j] == "#":
                    hashes += 1
                    j += 1
                if j < n and source[j] == '"':
                    end_marker = '"' + ("#" * hashes)
                    end = source.find(end_marker, j + 1)
                    raw_kind = "STR" if raw_prefix == 1 else "PREFIXED_STR"
                    if end == -1:
                        tokens.append((raw_kind, source[j + 1:]))
                        break
                    tokens.append((raw_kind, source[j + 1:end]))
                    i = end + len(end_marker)
                    continue
        # Normal, byte, or C string literals: "...", b"...", c"..."
        if ch == '"':
            str_prefix = 0
        elif not prev_ident and ch in ("b", "c") and i + 1 < n and source[i + 1] == '"':
            str_prefix = 1
        else:
            str_prefix = -1
        if str_prefix >= 0:
            j = i + str_prefix + 1
            buf = []
            while j < n:
                if source[j] == "\\" and j + 1 < n:
                    buf.append(source[j:j + 2])
                    j += 2
                elif source[j] == '"':
                    j += 1
                    break
                else:
                    buf.append(source[j])
                    j += 1
            kind = "STR" if str_prefix == 0 else "PREFIXED_STR"
            tokens.append((kind, "".join(buf)))
            i = j
            continue
        # Char or byte-char literals: 'x', '\n', b'x' (never consume lifetimes like 'a)
        if ch == "'" or (not prev_ident and ch == "b" and i + 1 < n and source[i + 1] == "'"):
            q = i + (2 if ch == "b" else 1)
            if q < n and source[q] == "\\" and q + 2 < n:
                end = source.find("'", q + 2)
                if end != -1 and end - q <= 10:
                    tokens.append(("CHAR", source[i:end + 1]))
                    i = end + 1
                    continue
            elif q + 1 < n and source[q] != "\n" and source[q + 1] == "'":
                tokens.append(("CHAR", source[i:q + 2]))
                i = q + 2
                continue
        if source.startswith("=>", i):
            tokens.append(("ARROW", "=>"))
            i += 2
            continue
        if ch.isalpha() or ch == "_":
            j = i + 1
            while j < n and (source[j].isalnum() or source[j] == "_"):
                j += 1
            tokens.append(("IDENT", source[i:j]))
            i = j
            continue
        tokens.append(("PUNCT", ch))
        i += 1
    return tokens


def has_match_arm(tokens, pattern_key, target_value):
    """Return True when a Rust match arm maps a |-separated string pattern containing pattern_key to target_value."""
    for idx in range(1, len(tokens) - 1):
        if tokens[idx] != ("ARROW", "=>") or tokens[idx + 1] != ("STR", target_value):
            continue
        j = idx - 1
        while j >= 0:
            if tokens[j][0] != "STR":
                break
            if tokens[j][1] == pattern_key:
                return True
            if j >= 1 and tokens[j - 1] == ("PUNCT", "|"):
                j -= 2
            else:
                break
    return False


# Fail-closed disclaimer matcher: only an unambiguous standalone sentence stating that
# Shopify has no / does not support `read_checkouts` (with no secondary clause or list
# instructing operators to grant it) is exempt from triggering guide drift.
EXEMPT_READ_CHECKOUTS_SENTENCE = re.compile(
    r"^Shopify\s+(?:has\s+no|does\s+not\s+(?:have|require|support|use))\s+(?:a\s+)?"
    r"`read_checkouts`(?:\s+scope)?(?:\s+for\s+`[A-Za-z0-9_]+`)?\.?$",
    re.IGNORECASE,
)


FENCE_OPEN_RE = re.compile(r"^ {0,3}(`{3,}|~{3,})(.*)$")
ATX_HEADING_RE = re.compile(r"^ {0,3}#{1,6}(?:[ \t]|$)")
BLOCK_START_RE = re.compile(r"^ {0,3}(?:>|(?:[-*+]|\d+[.)])[ \t]+\S)")
NON_PROSE_STRUCT_RE = re.compile(r"^(?:>|[-*+][ \t]+|\d+[.)][ \t]+|(?:=+|-+)[ \t]*$)")


def guide_requires_read_checkouts(guide_text):
    """Fail-closed check: return True if docs/shopify-guide.md mentions `read_checkouts`
    anywhere outside a top-level plain prose paragraph's standalone disclaimer sentence."""
    blocks = []
    current = []
    fence = None  # (char, length)

    def flush():
        nonlocal current
        if current:
            blocks.append(current)
            current = []

    for raw_line in guide_text.splitlines():
        if fence is not None:
            fchar, flen = fence
            if re.match(rf"^ {{0,3}}{re.escape(fchar)}{{{flen},}}[ \t]*$", raw_line):
                fence = None
            elif "`read_checkouts`" in raw_line:
                return True
            continue

        m = FENCE_OPEN_RE.match(raw_line)
        if m and not (m.group(1)[0] == "`" and "`" in m.group(2)):
            flush()
            fence = (m.group(1)[0], len(m.group(1)))
            if "`read_checkouts`" in raw_line:
                return True
            continue

        if not raw_line.strip(" \t"):
            flush()
            continue

        if ATX_HEADING_RE.match(raw_line):
            flush()
            if "`read_checkouts`" in raw_line:
                return True
            continue

        if BLOCK_START_RE.match(raw_line):
            flush()

        current.append(raw_line)
    flush()

    for block in blocks:
        joined = " ".join(line.strip(" \t") for line in block)
        if "`read_checkouts`" not in joined:
            continue
        is_plain_prose = all(
            not line[0] in (" ", "\t")
            and "|" not in line
            and not NON_PROSE_STRUCT_RE.match(line)
            for line in block
        )
        if not is_plain_prose:
            return True
        for sentence in re.split(r"(?<=[.!?])\s+", joined):
            if "`read_checkouts`" not in sentence:
                continue
            if not EXEMPT_READ_CHECKOUTS_SENTENCE.fullmatch(sentence.strip(" \t")):
                return True
    return False

def base_discrepancies(provider):
    """Disclose where this revision of the repository still disagrees with the provider requirement."""
    if provider != "shopify":
        return []
    requirement = "read_orders with the manage_abandoned_checkouts user permission"
    entries = []
    probe_tokens = rust_tokens(read_text(REPO / PROBES))
    if has_match_arm(probe_tokens, "locations", "read_locations"):
        entries.append(
            (
                "Locations scope preflight",
                "Fivetran's Shopify app requests its own scopes.",
                f"Shopify {shopify_api_version()} serves locations to read_locations or read_markets_home. On this "
                f"revision the Shopify scope check in {PROBES} requires read_locations for the locations stream and "
                "does not accept read_markets_home. That is narrower than the Shopify requirement. The check "
                "reports read_locations as missing for a token that holds read_markets_home instead.",
                PROBES,
            )
        )
    if has_match_arm(probe_tokens, "abandoned_checkouts", "read_checkouts"):
        entries.append(
            (
                "Abandoned checkout scope preflight",
                "Fivetran's Shopify app requests its own scopes.",
                f"Shopify {shopify_api_version()} serves abandonedCheckouts to {requirement}. On this revision the "
                f"Shopify scope check in {PROBES} still requires read_checkouts for the abandoned_checkouts "
                "stream. That is not the Shopify requirement. The check reports read_checkouts as missing for a "
                "token that Shopify accepts.",
                PROBES,
            )
        )
    if guide_requires_read_checkouts(read_text(REPO / GUIDE)):
        entries.append(
            (
                "Abandoned checkout scope in the Shopify guide",
                "Fivetran's Shopify app requests its own scopes.",
                f"On this revision {GUIDE} still lists read_checkouts for abandoned checkouts. That is not the "
                f"Shopify requirement, which is {requirement}.",
                GUIDE,
            )
        )
    return entries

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
    if not isinstance(project_vars.get(f"{provider}_schema"), str):
        fail(f"{shown(project / 'dbt_project.yml')} must set the {provider}_schema var")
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
        for topic, fivetran, archway, evidence in CURATED_DIFFERENCES[provider] + base_discrepancies(provider)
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
        "dbt_project": shown(project),
        "fivetran_schema": project_vars[f"{provider}_schema"],
        "tested_models": models,
        "tested_data_tests": tests,
        "tested_cycles": [1, 2],
        "required_feature_flags": [
            flag_entry(flag, value, "dbt_project.yml") for flag, value in sorted(project_vars.items())
        ],
        "required_provider_permissions": provider_permissions(provider),
        "known_semantic_differences": sorted(differences, key=lambda entry: entry["topic"]),
    }


USING_SWITCH = re.compile(r"var\(\s*['\"](\w*using\w*)['\"]\s*,\s*(\w+)\s*\)")


def switch_defaults(texts, where):
    """Read the default of every Boolean `*using*` switch in the given texts."""
    switches = {"true": True, "false": False}
    defaults = {}
    for text in texts:
        for flag, default in USING_SWITCH.findall(text):
            defaults.setdefault(flag, set()).add(switches.get(default.lower()))
    # A switch with a non-Boolean default, such as none, has no enabled or disabled state to record.
    defaults = {flag: values for flag, values in defaults.items() if None not in values}
    mixed = sorted(flag for flag, values in defaults.items() if len(values) > 1)
    if mixed:
        fail(f"{where} disagree on the default of {mixed}")
    return {flag: next(iter(values)) for flag, values in defaults.items()}


def package_default_flags(package_dir, project_vars):
    """Read the switch defaults of the installed package, keeping its SQL and its source YAML apart.

    The model and macro SQL decides which models build. The `enabled:` lines of the source YAML decide
    which sources exist. The two can disagree, so each entry records both.
    """
    sql = [read_text(path) for folder in ("models", "macros") for path in sorted((package_dir / folder).rglob("*.sql"))]
    source_yaml = [
        "\n".join(line for line in read_text(path).splitlines() if line.lstrip().startswith("enabled:"))
        for path in sorted((package_dir / "models").rglob("*.yml"))
    ]
    models = switch_defaults(sql, f"{package_dir.name} models")
    sources = switch_defaults(source_yaml, f"{package_dir.name} source YAML")
    flags = []
    for flag in sorted(set(models) | set(sources)):
        if flag in project_vars:
            continue
        model, source = models.get(flag), sources.get(flag)
        entry = flag_entry(flag, source if model is None else model, "package_default")
        flags.append(entry | {"package_model_default": model, "package_source_default": source})
    return flags


IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def quote_ident(name):
    """Quote a schema or relation name for SQL. Refuse any name outside the plain identifier grammar."""
    if not isinstance(name, str) or not IDENTIFIER.fullmatch(name):
        fail(f"unsupported SQL identifier {name!r}")
    return '"' + name.replace('"', '""') + '"'


def read_relations(db, schema, semantics, provider):
    quoted_schema = quote_ident(schema)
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
    quoted = {name: f"{quoted_schema}.{quote_ident(name)}" for name in sorted(kinds)}
    relations = []
    for name in sorted(kinds):
        known = semantics.get(name)
        if known is None:
            fail(f"{schema}.{name} is missing from {MATRIX_DOC}")
        populated = db.execute(f"select exists (select 1 from {quoted[name]})").fetchone()[0]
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
    """Read the whole top-level version of an installed package, including any prerelease or build suffix."""
    for line in read_text(package_dir / "dbt_project.yml").splitlines():
        if line.startswith("version:"):
            return yaml_text(line.partition(":")[2]) or None
    return None


def check_installed(provider, package):
    """Refuse an installed package whose version is not exactly the locked one."""
    package_dir = INSTALLED_PACKAGE_DIRS[provider]
    if not package_dir.is_dir():
        fail(f"run dbt deps and dbt build in {package['dbt_project']} first")
    installed, locked = installed_version(package_dir), package["package"]["version"]
    if installed != locked:
        fail(
            f"{provider}: version drift, installed {package['package']['name']} is {installed}, "
            f"package-lock.yml locks {locked}"
        )


def read_database(provider, database, schema, semantics):
    """Read the relations of one reporting database, read-only."""
    env_name = f"{provider.upper()}_DUCKDB"
    try:
        import duckdb
    except ImportError:
        fail("--verify and --update need the duckdb Python module. Install it, or run --verify-static.")
    try:
        with duckdb.connect(database, read_only=True) as db:
            return read_relations(db, schema, semantics, provider)
    except duckdb.Error as error:
        detail = " ".join(str(error).split())[:300] or type(error).__name__
        fail(f"{env_name}: cannot read {Path(database).name}: {detail}")


def live_package(provider, matrix, package):
    """Complete a static package entry from the built reporting database and its dbt project."""
    project = PROJECT_DIRS[provider]
    manifest_path = project / "target" / "manifest.json"
    env_name = f"{provider.upper()}_DUCKDB"
    database = os.environ.get(env_name)
    if not database or not Path(database).is_file():
        fail(f"{env_name} must name the built {provider} reporting database")
    if not manifest_path.is_file():
        fail(f"run dbt deps and dbt build in {package['dbt_project']} first")
    relations = read_database(provider, database, package["fivetran_schema"], relation_semantics(provider, matrix))
    provided = {relation["name"] for relation in relations}
    manifest = parse_json(read_text(manifest_path), manifest_path)
    if not isinstance(manifest, dict) or not {"sources", "disabled"} <= set(manifest):
        fail(f"{shown(manifest_path)} is not a dbt manifest. Run dbt build again.")
    unsupported, enabled_sources = unsupported_tables(provider, manifest, provided)
    for relation in relations:
        relation["package_source"] = "enabled" if relation["name"] in enabled_sources else "not_defined"
    project_vars = read_project_vars(project / "dbt_project.yml")
    package["required_feature_flags"] = sorted(
        package["required_feature_flags"] + package_default_flags(INSTALLED_PACKAGE_DIRS[provider], project_vars),
        key=lambda flag: flag["name"],
    )
    package["relations"] = relations
    package["unsupported_fivetran_tables"] = unsupported
    return package


def load_matrix():
    matrix = parse_json(read_text(MATRIX_PATH), MATRIX_PATH)
    if not isinstance(matrix, dict) or not {"packs", "global_deviations"} <= set(matrix):
        fail(f"{shown(MATRIX_PATH)} is not a compatibility matrix")
    return matrix


def build_contract():
    matrix = load_matrix()
    packages = {provider: static_package(provider, matrix) for provider in sorted(PROJECT_DIRS)}
    # Check every installed version before any database is opened.
    for provider, package in packages.items():
        check_installed(provider, package)
    return {
        "schema": SCHEMA,
        "generated_by": "examples/dbt_upstream_shopify/upstream_contract.py --update",
        "global_semantic_differences": matrix["global_deviations"],
        "packages": [live_package(provider, matrix, package) for provider, package in packages.items()],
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


JSON_KINDS = {list: "a list", dict: "an object", str: "a string"}


def expect(value, kind, label):
    """Refuse a contract value of the wrong JSON type before anything sorts, hashes or iterates it."""
    if not isinstance(value, kind):
        fail(f"{label} must be {JSON_KINDS[kind]}, found {json.dumps(value, sort_keys=True)[:80]}")
    return value


def expect_entries(value, label, key="name"):
    """Require a list of objects that each hold a string under the given key."""
    for entry in expect(value, list, label):
        expect(expect(entry, dict, f"{label}: each entry").get(key), str, f"{label}: each {key}")
    return value


def expect_package_types(package, where):
    """Require the JSON type of every nested collection that the checks below sort, hash or iterate."""
    for key in ("name", "version"):
        expect(expect(package["package"], dict, f"{where}: package").get(key), str, f"{where}: package.{key}")
    for relation in expect_entries(package["relations"], f"{where}: relations"):
        label = f"{where}.{relation['name']}"
        expect_entries(relation.get("columns"), f"{label}: columns")
        if "soft_delete_column" in relation:
            expect(relation["soft_delete_column"], str, f"{label}: soft_delete_column")
    expect_entries(package["unsupported_fivetran_tables"], f"{where}: unsupported_fivetran_tables")
    expect_entries(package["required_feature_flags"], f"{where}: required_feature_flags")
    expect(package["required_provider_permissions"], dict, f"{where}: required_provider_permissions")
    expect_entries(package["known_semantic_differences"], f"{where}: known_semantic_differences", "evidence")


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
    if not isinstance(packages, list) or not all(isinstance(package, dict) for package in packages):
        return errors + ["packages must be a list of objects"]
    if [package.get("provider") for package in packages] != sorted(PROJECT_DIRS):
        return errors + [f"packages must be exactly {sorted(PROJECT_DIRS)}"]
    for package in packages:
        where = package["provider"]
        if set(package) != PACKAGE_KEYS:
            errors.append(f"{where}: keys differ by {sorted(set(package) ^ PACKAGE_KEYS)}")
            continue
        expect_package_types(package, where)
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
                if (
                    set(column) != {"name", "type", "nullable"}
                    or not isinstance(column["name"], str)
                    or not column["name"].strip()
                    or not isinstance(column["type"], str)
                    or not column["type"].strip()
                    or not isinstance(column["nullable"], bool)
                ):
                    errors.append(f"{label}: malformed column {column}")
            if relation["status"] not in ("populated", "intentionally_empty"):
                errors.append(f"{label}: unknown status {relation['status']!r}")
            empty_reason = relation.get("empty_reason")
            valid_empty_reason = isinstance(empty_reason, str) and bool(empty_reason.strip())
            if (relation["status"] == "intentionally_empty") != valid_empty_reason or (
                "empty_reason" in relation and not valid_empty_reason
            ):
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
            if "soft_delete_column" in relation and relation["soft_delete_column"] not in names:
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
            keys = {"name", "set_by", "state", "value"}
            if flag.get("set_by") == "package_default":
                # A package switch records its SQL default and its source YAML default, which can differ.
                keys |= {"package_model_default", "package_source_default"}
                model, source = flag.get("package_model_default"), flag.get("package_source_default")
                chosen = source if model is None else model
                if not isinstance(chosen, bool) or source not in (True, False, None) or flag.get("value") is not chosen:
                    errors.append(f"{where}: malformed feature flag {flag}")
                    continue
            if set(flag) != keys or flag["state"] not in ("enabled", "disabled", "set"):
                errors.append(f"{where}: malformed feature flag {flag}")
        permissions = package["required_provider_permissions"]
        if not permissions.get("auth_mechanism") or not (permissions.get("scopes") or permissions.get("read_endpoints")):
            errors.append(f"{where}: required_provider_permissions needs an auth_mechanism and scopes or read_endpoints")
        if not package["known_semantic_differences"]:
            errors.append(f"{where}: known semantic differences must not be empty")
    return errors


def static_errors(contract, matrix=None):
    """Check a contract against packages.yml, package-lock.yml, dbt_project.yml, check_results.py and the matrix."""
    errors = structure_errors(contract)
    if errors:
        return errors
    matrix = matrix or load_matrix()
    if contract["global_semantic_differences"] != matrix["global_deviations"]:
        errors.append(f"global_semantic_differences drifted from {MATRIX_DOC}")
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


def load_contract(path=None):
    """Return the text of the contract file and the object it holds."""
    path = path or CONTRACT_PATH
    if not path.is_file():
        fail(f"{shown(path)} is missing. Run --update.")
    text = read_text(path)
    contract = parse_json(text, path)
    if not isinstance(contract, dict):
        fail(f"{shown(path)} must be a JSON object")
    return text, contract


def read_contract(path=None):
    return load_contract(path)[1]


def run(args):
    """Run one mode and return the errors it found."""
    if args.update:
        contract = build_contract()
        errors = static_errors(contract)
        if not errors:
            CONTRACT_PATH.write_text(render(contract))
            print(f"wrote {shown(CONTRACT_PATH)}")
        return errors
    text, contract = load_contract()
    errors = static_errors(contract)
    if text != render(contract):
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
    return errors


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--verify", action="store_true")
    mode.add_argument("--verify-static", action="store_true")
    mode.add_argument("--update", action="store_true")
    args = parser.parse_args(argv)
    try:
        errors = run(args)
    except ContractError as error:
        errors = [str(error)]
    except OSError as error:
        errors = [f"cannot read or write {shown(error.filename) if error.filename else 'a file'}: {error.strerror or error}"]
    for error in errors:
        print(f"upstream contract: {error}", file=sys.stderr)
    return 1 if errors else 0


if __name__ == "__main__":
    raise SystemExit(main())

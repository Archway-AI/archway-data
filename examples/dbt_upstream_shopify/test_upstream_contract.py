"""Check the committed upstream dbt contract and the drift its verifier reports."""

import contextlib
import copy
import importlib.util
import io
import os
import re
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))

import upstream_contract as uc  # noqa: E402

EXPECTED = {
    "klaviyo": ("fivetran/klaviyo", "1.6.0", 18, 20, "klaviyo_fivetran"),
    "shopify": ("fivetran/shopify", "1.12.0", 103, 104, "shopify_fivetran"),
    "stripe": ("fivetran/stripe", "1.12.0", 63, 48, "stripe_fivetran"),
}


def package(contract, provider):
    return next(entry for entry in contract["packages"] if entry["provider"] == provider)


def relation(contract, provider, name):
    return next(entry for entry in package(contract, provider)["relations"] if entry["name"] == name)


def run_main(*argv):
    """Run the CLI in process and return its exit code and stderr."""
    stderr = io.StringIO()
    with contextlib.redirect_stderr(stderr), contextlib.redirect_stdout(io.StringIO()):
        code = uc.main(list(argv))
    return code, stderr.getvalue()


def write_installed_package(folder, provider, version_line):
    package_dir = Path(folder) / provider
    package_dir.mkdir()
    (package_dir / "dbt_project.yml").write_text(f"name: '{provider}'\n{version_line}\nconfig-version: 2\n")
    return package_dir


class CommittedContract(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.text = uc.CONTRACT_PATH.read_text()
        cls.contract = uc.read_contract()

    def test_passes_static_verification(self):
        self.assertEqual(uc.static_errors(self.contract), [])
        self.assertEqual(uc.main(["--verify-static"]), 0)

    def test_is_deterministic_and_portable(self):
        self.assertEqual(self.text, uc.render(self.contract))
        for marker in ("/Users/", "/home/", "/tmp/", "generated_at", ".duckdb"):
            self.assertNotIn(marker, self.text)

    def test_covers_the_three_tested_packages(self):
        self.assertEqual(self.contract["schema"], "archway.upstream-dbt-contract/1")
        actual = {
            entry["provider"]: (
                entry["package"]["name"], entry["package"]["version"],
                entry["tested_models"], entry["tested_data_tests"], entry["fivetran_schema"],
            )
            for entry in self.contract["packages"]
        }
        self.assertEqual(actual, EXPECTED)

    def test_discloses_unsupported_shopify_tables(self):
        listed = {entry["name"]: entry for entry in package(self.contract, "shopify")["unsupported_fivetran_tables"]}
        for name in ("payout", "metafield", "balance_transaction"):
            self.assertTrue(listed[name]["reason"] and listed[name]["impact"], name)

    def test_records_project_feature_flags(self):
        flags = {flag["name"]: flag for flag in package(self.contract, "stripe")["required_feature_flags"]}
        self.assertEqual(flags["stripe__using_subscription_history"]["state"], "enabled")
        self.assertEqual(flags["stripe__using_subscription_history"]["set_by"], "dbt_project.yml")
        self.assertEqual(flags["stripe__using_credit_notes"]["state"], "disabled")

    def test_no_view_claims_fivetran_deleted(self):
        for entry in self.contract["packages"]:
            for view in entry["relations"]:
                self.assertNotEqual(view["deletion_semantics"], "_fivetran_deleted", view["name"])

    def test_shopify_permissions_match_the_provider_not_the_guide(self):
        # These are Shopify's 2026-10 requirements. docs/shopify-guide.md is deliberately not consulted.
        permissions = package(self.contract, "shopify")["required_provider_permissions"]
        scopes = {scope["permission"]: scope for scope in permissions["scopes"]}
        self.assertNotIn("read_checkouts", scopes)
        for scope in scopes.values():
            self.assertNotIn("read_checkouts", scope.get("alternatives", []))
            self.assertNotIn("read_checkouts", scope["required_for"])
        self.assertEqual(scopes["read_orders"]["kind"], "access_scope")
        self.assertIn("abandoned checkouts", scopes["read_orders"]["required_for"].lower())
        self.assertEqual(scopes["manage_abandoned_checkouts"]["kind"], "user_permission")
        self.assertIn("read_orders", scopes["manage_abandoned_checkouts"]["required_for"])
        self.assertEqual(scopes["read_locations"]["kind"], "access_scope")
        self.assertEqual(scopes["read_locations"]["alternatives"], ["read_markets_home"])
        self.assertEqual(permissions["api_version"], "2026-10")

    def test_shopify_discloses_the_read_checkouts_preflight_on_this_base(self):
        probes = (uc.REPO / uc.PROBES).read_text()
        differences = package(self.contract, "shopify")["known_semantic_differences"]
        disclosed = [entry for entry in differences if entry["topic"] == "Abandoned checkout scope preflight"]
        # The disclosure exists exactly while the scope preflight still asks for read_checkouts.
        self.assertEqual(bool(disclosed), uc.has_match_arm(uc.rust_tokens(probes), "abandoned_checkouts", "read_checkouts"))
        for entry in disclosed:
            self.assertIn("read_checkouts", entry["archway"])
            self.assertIn("read_orders", entry["archway"])
            self.assertIn("manage_abandoned_checkouts", entry["archway"])
            self.assertIn("not the Shopify requirement", entry["archway"])

    def test_shopify_discloses_the_locations_preflight_on_this_base(self):
        probes = (uc.REPO / uc.PROBES).read_text()
        differences = package(self.contract, "shopify")["known_semantic_differences"]
        disclosed = [entry for entry in differences if entry["topic"] == "Locations scope preflight"]
        # The disclosure exists exactly while the scope preflight asks for read_locations alone.
        strict = uc.has_match_arm(uc.rust_tokens(probes), "locations", "read_locations")
        self.assertEqual(len(disclosed), int(strict))
        for entry in disclosed:
            self.assertEqual(entry["evidence"], uc.PROBES)
            self.assertIn("read_locations", entry["archway"])
            self.assertIn("does not accept read_markets_home", entry["archway"])

    def test_stripe_separates_key_resources_from_endpoints(self):
        permissions = package(self.contract, "stripe")["required_provider_permissions"]
        self.assertEqual(
            permissions["auth_mechanism"],
            "STRIPE_API_KEY (standard secret key or restricted API key rk_* with Read access)",
        )
        # Stripe restricted API keys start with rk_live_ or rk_test_.
        self.assertNotIn("rak_", uc.render(self.contract))
        self.assertNotIn("scopes", permissions)
        text = uc.render(permissions)
        for synthesized in ("read prices", "read balance_transactions", "read charges"):
            self.assertNotIn(synthesized, text)
        resources = permissions["restricted_key_read_resources"]
        self.assertEqual(resources, sorted(set(resources)))
        for resource in ("Balance", "Charges and Refunds", "Credit Notes", "Customers", "Invoices", "Prices", "Subscriptions"):
            self.assertIn(resource, resources)
        self.assertEqual(sorted(set(permissions["read_endpoint_resources"].values())), resources)
        self.assertEqual(sorted(permissions["read_endpoint_resources"]), permissions["read_endpoints"])

    def test_stripe_read_endpoints_cover_every_pack_stream(self):
        endpoints = package(self.contract, "stripe")["required_provider_permissions"]["read_endpoints"]
        self.assertEqual(endpoints, sorted(set(endpoints)))
        self.assertIn("/v1/invoices/{invoice_id}/lines", endpoints)
        self.assertIn("/v1/subscription_items", endpoints)
        # Read the pack source independently of the generator.
        source = (uc.REPO / "crates/archway-data-rest/src/erd_generator/stripe_recharge.rs").read_text()
        body = source[source.index("pub(super) fn stripe()"):source.index("fn recharge_list")]
        expected = {f"/v1/{name}" for name in re.findall(r'stripe_(?:list|created)\(\s*"(\w+)"', body)}
        expected |= set(re.findall(r'"(/v1/[^"]+)"', body))
        self.assertEqual(len(expected), 14)
        self.assertEqual(endpoints, sorted(expected))
        self.assertEqual(endpoints, uc.stripe_read_endpoints())

    def test_klaviyo_keeps_its_seven_scopes(self):
        permissions = package(self.contract, "klaviyo")["required_provider_permissions"]
        self.assertEqual(
            [scope["permission"] for scope in permissions["scopes"]],
            ["campaigns:read", "events:read", "flows:read", "lists:read", "metrics:read", "profiles:read", "segments:read"],
        )

    def test_records_model_and_source_defaults_separately(self):
        flags = {flag["name"]: flag for flag in package(self.contract, "stripe")["required_feature_flags"]}
        credit_notes = flags["stripe__using_credit_notes"]
        self.assertEqual(credit_notes["set_by"], "package_default")
        self.assertIs(credit_notes["package_model_default"], False)
        self.assertIs(credit_notes["package_source_default"], True)
        self.assertEqual((credit_notes["value"], credit_notes["state"]), (False, "disabled"))
        invoices = flags["stripe__using_invoices"]
        self.assertEqual((invoices["package_model_default"], invoices["package_source_default"]), (True, True))
        self.assertNotIn("package_model_default", flags["stripe__using_subscription_history"])


class StaticDrift(unittest.TestCase):
    def setUp(self):
        self.contract = uc.read_contract()

    def assert_reports(self, fragment):
        errors = uc.static_errors(self.contract)
        self.assertTrue(any(fragment in error for error in errors), errors)

    def test_package_version_drift(self):
        package(self.contract, "shopify")["package"]["version"] = "1.11.0"
        self.assert_reports("shopify: version drift")

    def test_model_count_drift(self):
        package(self.contract, "stripe")["tested_models"] = 62
        self.assert_reports("stripe: tested_models drifted")

    def test_feature_flag_drift(self):
        flags = package(self.contract, "stripe")["required_feature_flags"]
        next(flag for flag in flags if flag["name"] == "stripe__using_subscription_history")["value"] = False
        self.assert_reports("stripe: required_feature_flags drifted")

    def test_missing_view(self):
        relations = package(self.contract, "klaviyo")["relations"]
        relations[:] = [entry for entry in relations if entry["name"] != "event"]
        self.assert_reports("klaviyo: missing view event")

    def test_missing_column(self):
        columns = relation(self.contract, "shopify", "order")["columns"]
        columns[:] = [column for column in columns if column["name"] != "total_price"]
        self.assert_reports("shopify.order: column drift")

    def test_missing_unsupported_table(self):
        tables = package(self.contract, "shopify")["unsupported_fivetran_tables"]
        tables[:] = [entry for entry in tables if entry["name"] != "payout"]
        self.assert_reports("shopify: missing unsupported-table entry payout")

    def test_unsupported_table_needs_reason_and_impact(self):
        package(self.contract, "shopify")["unsupported_fivetran_tables"][0]["impact"] = ""
        self.assert_reports("needs a reason and an impact")

    def test_empty_relation_needs_a_reason(self):
        relation(self.contract, "stripe", "payout")["status"] = "intentionally_empty"
        self.assert_reports("stripe.payout: empty_reason is required")

    def test_semantics_drift(self):
        relation(self.contract, "stripe", "charge")["deletion_semantics"] = "window_replace"
        self.assert_reports("stripe.charge: deletion_semantics drifted")

    def test_unknown_schema(self):
        self.contract["schema"] = "archway.upstream-dbt-contract/2"
        self.assert_reports("schema is")

    def test_read_checkouts_cannot_return_as_a_shopify_scope(self):
        scopes = package(self.contract, "shopify")["required_provider_permissions"]["scopes"]
        scopes.append({"permission": "read_checkouts", "kind": "access_scope", "required_for": "r", "basis": "b"})
        scopes.sort(key=lambda scope: scope["permission"])
        self.assert_reports("shopify: required_provider_permissions drifted")

    def preflight_topics(self, probes):
        """List the scope preflight disclosures the generator derives from the given probes.rs text."""
        real = uc.read_text

        def read(path):
            return probes if Path(path) == uc.REPO / uc.PROBES else real(path)

        with mock.patch.object(uc, "read_text", read):
            return [topic for topic, _, _, evidence in uc.base_discrepancies("shopify") if evidence == uc.PROBES]

    def test_locations_preflight_disclosure_follows_probes(self):
        strict = 'match name {\n    "locations" => "read_locations",\n    _ => continue,\n}\n'
        self.assertEqual(self.preflight_topics(strict), ["Locations scope preflight"])
        self.assertEqual(self.preflight_topics(strict.replace("=> ", "=>\n        ")), ["Locations scope preflight"])
        # Comments or unrelated text mentioning read_markets_home must NOT hide the narrow arm.
        self.assertEqual(
            self.preflight_topics(strict + "// TODO accept read_markets_home\n"),
            ["Locations scope preflight"],
        )
        self.assertEqual(
            self.preflight_topics(strict + "/* read_markets_home */\n"),
            ["Locations scope preflight"],
        )
        # Replacing the single-scope arm clears the disclosure.
        self.assertEqual(
            self.preflight_topics('"locations" => &["read_locations", "read_markets_home"],\n'),
            [],
        )
        self.assertEqual(self.preflight_topics('"locations" => "read_locations|read_markets_home",\n'), [])
        self.assertEqual(self.preflight_topics("fn required_shopify_scopes() {}\n"), [])
        both = strict + '"abandoned_checkouts" | "checkouts" => "read_checkouts",\n'
        self.assertEqual(
            self.preflight_topics(both), ["Locations scope preflight", "Abandoned checkout scope preflight"]
        )
        self.assertEqual(uc.base_discrepancies("stripe"), [])

    def test_non_string_column_type_or_empty_reason_fails_static_verification(self):
        base = copy.deepcopy(self.contract)
        for label, mutate, expected in [
            ("list column type", lambda c: c["packages"][0]["relations"][0]["columns"][0].__setitem__("type", ["VARCHAR"]), "malformed column"),
            ("blank column type", lambda c: c["packages"][0]["relations"][0]["columns"][0].__setitem__("type", "   "), "malformed column"),
            ("blank column name", lambda c: c["packages"][0]["relations"][0]["columns"][0].__setitem__("name", "  "), "malformed column"),
            ("non-string empty_reason", lambda c: c["packages"][0]["relations"][0].update({"status": "intentionally_empty", "empty_reason": ["x"]}), "empty_reason is required"),
        ]:
            with self.subTest(label):
                self.contract = copy.deepcopy(base)
                mutate(self.contract)
                self.assert_reports(expected)

    def test_stale_locations_disclosure_is_drift(self):
        differences = package(self.contract, "shopify")["known_semantic_differences"]
        kept = [entry for entry in differences if entry["topic"] != "Locations scope preflight"]
        if len(kept) == len(differences):
            self.skipTest("probes.rs accepts read_markets_home on this base")
        differences[:] = kept
        self.assert_reports("shopify: known_semantic_differences drifted")

    def test_missing_stripe_endpoint(self):
        permissions = package(self.contract, "stripe")["required_provider_permissions"]
        permissions["read_endpoints"].remove("/v1/subscription_items")
        self.assert_reports("stripe: required_provider_permissions drifted")

    def test_new_stripe_stream_needs_a_key_resource(self):
        with mock.patch.dict(uc.STRIPE_ENDPOINT_RESOURCES):
            del uc.STRIPE_ENDPOINT_RESOURCES["/v1/subscription_items"]
            with self.assertRaisesRegex(uc.ContractError, "/v1/subscription_items"):
                uc.static_package("stripe", uc.load_matrix())

    def test_conflicting_defaults_must_be_recorded(self):
        flags = package(self.contract, "stripe")["required_feature_flags"]
        del next(flag for flag in flags if flag["name"] == "stripe__using_credit_notes")["package_source_default"]
        self.assert_reports("stripe: malformed feature flag")


class LiveDrift(unittest.TestCase):
    def setUp(self):
        self.committed = package(uc.read_contract(), "shopify")
        self.live = copy.deepcopy(self.committed)

    def assert_reports(self, fragment):
        errors = uc.package_drift(self.committed, self.live)
        self.assertTrue(any(fragment in error for error in errors), errors)

    def live_relation(self, name):
        return next(entry for entry in self.live["relations"] if entry["name"] == name)

    def test_identical_packages_have_no_drift(self):
        self.assertEqual(uc.package_drift(self.committed, self.live), [])

    def test_version_drift(self):
        self.live["package"]["version"] = "1.13.0"
        self.assert_reports("shopify: version drift")

    def test_missing_view(self):
        self.live["relations"] = [entry for entry in self.live["relations"] if entry["name"] != "refund"]
        self.assert_reports("shopify: missing view shopify_fivetran.refund")

    def test_missing_column(self):
        self.live_relation("order")["columns"].pop(0)
        self.assert_reports("shopify.order: missing column _fivetran_synced")

    def test_new_column(self):
        self.live_relation("order")["columns"].append({"name": "zz_new", "type": "VARCHAR", "nullable": True})
        self.assert_reports("shopify.order: column zz_new is not in the contract")

    def test_type_drift(self):
        column = next(entry for entry in self.live_relation("order")["columns"] if entry["name"] == "total_price")
        column["type"] = "DOUBLE"
        self.assert_reports("shopify.order.total_price: type drift")

    def test_nullability_drift(self):
        self.live_relation("order")["columns"][0]["nullable"] = False
        self.assert_reports("shopify.order._fivetran_synced: nullable drift")

    def test_unexpected_empty_relation(self):
        self.live_relation("location")["status"] = "intentionally_empty"
        self.assert_reports("shopify.location: contract says populated, database says intentionally_empty")

    def test_missing_unsupported_table(self):
        self.live["unsupported_fivetran_tables"].append(
            {"name": "zz_new_source", "origin": "dbt_package_source", "package_source": "enabled",
             "reason": "r", "impact": "i"}
        )
        self.assert_reports("shopify: missing unsupported-table entry zz_new_source")

    def test_package_default_flag_drift(self):
        self.live["required_feature_flags"][1]["state"] = "changed"
        self.assert_reports("shopify: required_feature_flags drift")


@unittest.skipUnless(importlib.util.find_spec("duckdb"), "needs the duckdb module")
class DatabaseRead(unittest.TestCase):
    def read(self, rows):
        import duckdb

        semantics = uc.relation_semantics("klaviyo", uc.load_matrix())
        with tempfile.TemporaryDirectory() as folder, duckdb.connect(str(Path(folder) / "t.duckdb")) as db:
            db.execute("create schema klaviyo_fivetran")
            db.execute(f"create view klaviyo_fivetran.list as select * from ({rows}) t(id, name)")
            return uc.read_relations(db, "klaviyo_fivetran", semantics, "klaviyo")

    def test_reads_types_nullability_and_status(self):
        (view,) = self.read("values ('a', 1)")
        self.assertEqual((view["name"], view["relation_type"], view["status"]), ("list", "view", "populated"))
        self.assertEqual(
            view["columns"],
            [{"name": "id", "type": "VARCHAR", "nullable": True}, {"name": "name", "type": "INTEGER", "nullable": True}],
        )

    def test_refuses_an_unexpected_empty_relation(self):
        with self.assertRaisesRegex(uc.ContractError, "unexpected empty relation klaviyo_fivetran.list"):
            self.read("select 'a', 1 where false")

    def test_rejects_an_unsupported_schema_name_before_any_query(self):
        db = mock.Mock()
        for schema in ('klaviyo"fivetran', "klaviyo; drop", ""):
            with self.assertRaisesRegex(uc.ContractError, "unsupported SQL identifier"):
                uc.read_relations(db, schema, {}, "klaviyo")
        db.execute.assert_not_called()

    def test_rejects_an_unsupported_relation_name(self):
        import duckdb

        with tempfile.TemporaryDirectory() as folder, duckdb.connect(str(Path(folder) / "t.duckdb")) as db:
            db.execute("create schema klaviyo_fivetran")
            db.execute('create view klaviyo_fivetran."li st" as select 1 as id')
            with self.assertRaisesRegex(uc.ContractError, "unsupported SQL identifier 'li st'"):
                uc.read_relations(db, "klaviyo_fivetran", {"li st": {}}, "klaviyo")

    def test_reports_an_invalid_database_file(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "broken.duckdb"
            path.write_text("this is not a DuckDB database\n" * 400)
            with self.assertRaisesRegex(uc.ContractError, "KLAVIYO_DUCKDB: cannot read broken.duckdb") as caught:
                uc.read_database("klaviyo", str(path), "klaviyo_fivetran", {})
        self.assertNotIn("\n", str(caught.exception))


class VersionParsing(unittest.TestCase):
    def installed(self, version_line):
        with tempfile.TemporaryDirectory() as folder:
            return uc.installed_version(write_installed_package(folder, "shopify", version_line))

    def test_installed_version_keeps_prerelease_and_build_suffixes(self):
        self.assertEqual(self.installed('version: "1.12.0-rc.1"'), "1.12.0-rc.1")
        self.assertEqual(self.installed("version: '1.12.0+build.1'"), "1.12.0+build.1")
        self.assertEqual(self.installed("version:   1.12.0-rc.1+build.7   # pinned"), "1.12.0-rc.1+build.7")
        self.assertEqual(self.installed("version: '1.12.0'"), "1.12.0")
        self.assertEqual(self.installed('version: "1.12.0 # not a comment"'), "1.12.0 # not a comment")

    def test_installed_version_is_none_without_a_version(self):
        self.assertIsNone(self.installed("profile: x"))

    def test_lockfile_versions_keep_prerelease_and_build_suffixes(self):
        with tempfile.TemporaryDirectory() as folder:
            lock = Path(folder) / "package-lock.yml"
            lock.write_text(
                "packages:\n"
                "  - name: shopify\n"
                "    package: fivetran/shopify\n"
                "    version: 1.12.0-rc.1 # candidate\n"
                "  - package: fivetran/stripe\n"
                '    version: "1.12.0+build.1"\n'
                "  - package: fivetran/klaviyo\n"
                "    version: 'true'\n"
                "sha1_hash: abc123\n"
            )
            pins, sha1 = uc.read_package_pins(lock)
        self.assertEqual([pin["version"] for pin in pins], ["1.12.0-rc.1", "1.12.0+build.1", "true"])
        self.assertEqual(sha1, "abc123")


class CommandLine(unittest.TestCase):
    """Every expected failure ends in a short message on stderr and a nonzero exit, never a traceback."""

    def assert_clean_failure(self, result, fragment):
        code, stderr = result
        self.assertEqual(code, 1, stderr)
        self.assertIn(fragment, stderr)
        self.assertNotIn("Traceback", stderr)
        for line in stderr.splitlines():
            self.assertTrue(line.startswith("upstream contract: "), line)

    def installed_packages(self, folder, **overrides):
        versions = {provider: expected[1] for provider, expected in EXPECTED.items()} | overrides
        return {
            provider: write_installed_package(folder, provider, f"version: '{version}'")
            for provider, version in versions.items()
        }

    def test_verify_exits_nonzero_on_a_prerelease_install(self):
        with tempfile.TemporaryDirectory() as folder:
            installed = self.installed_packages(folder, shopify="1.12.0-rc.1")
            with mock.patch.object(uc, "INSTALLED_PACKAGE_DIRS", installed):
                result = run_main("--verify")
        self.assert_clean_failure(result, "shopify: version drift, installed fivetran/shopify is 1.12.0-rc.1")
        self.assertIn("locks 1.12.0", result[1])

    def test_update_refuses_a_prerelease_install(self):
        with tempfile.TemporaryDirectory() as folder:
            installed = self.installed_packages(folder, stripe="1.12.0+build.1")
            before = uc.CONTRACT_PATH.read_bytes()
            with mock.patch.object(uc, "INSTALLED_PACKAGE_DIRS", installed):
                result = run_main("--update")
        self.assert_clean_failure(result, "stripe: version drift, installed fivetran/stripe is 1.12.0+build.1")
        self.assertEqual(uc.CONTRACT_PATH.read_bytes(), before)

    def test_malformed_contract_json(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "upstream-dbt-contract.json"
            path.write_text('{"schema": "archway.upstream-dbt-contract/1", "packages": [')
            with mock.patch.object(uc, "CONTRACT_PATH", path):
                for mode in ("--verify-static", "--verify"):
                    self.assert_clean_failure(run_main(mode), "upstream-dbt-contract.json is not valid JSON")

    def test_contract_that_is_not_an_object(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "upstream-dbt-contract.json"
            path.write_text("[]\n")
            with mock.patch.object(uc, "CONTRACT_PATH", path):
                self.assert_clean_failure(run_main("--verify-static"), "must be a JSON object")

    def verify_static(self, edit):
        """Run --verify-static on a copy of the committed contract after one edit."""
        contract = uc.read_contract()
        edit(contract)
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "upstream-dbt-contract.json"
            path.write_text(uc.render(contract))
            with mock.patch.object(uc, "CONTRACT_PATH", path):
                return run_main("--verify-static")

    def test_wrongly_typed_collections(self):
        def put(path, value):
            def edit(contract):
                node = package(contract, "shopify")
                for key in path[:-1]:
                    node = node[key]
                node[path[-1]] = value
            return edit

        def replace_package(contract):
            contract["packages"][1] = "shopify"

        cases = [
            (put(["relations"], None), "shopify: relations must be a list, found null"),
            (put(["relations"], {"order": {}}), "shopify: relations must be a list"),
            (put(["relations", 0], "abandoned_checkout"), "shopify: relations: each entry must be an object"),
            (put(["relations", 0, "name"], ["a"]), "shopify: relations: each name must be a string"),
            (put(["relations", 0, "columns"], None), "shopify.abandoned_checkout: columns must be a list, found null"),
            (put(["relations", 0, "columns", 0], "id"), "shopify.abandoned_checkout: columns: each entry must be an object"),
            (put(["relations", 0, "columns", 0, "name"], {}), "shopify.abandoned_checkout: columns: each name must be a string"),
            (put(["relations", 0, "columns"], []), "shopify.abandoned_checkout: columns must be a non-empty list"),
            (put(["relations", 0, "soft_delete_column"], ["id"]), "soft_delete_column must be a string"),
            (put(["package"], None), "shopify: package must be an object, found null"),
            (put(["package", "version"], 1.12), "shopify: package.version must be a string, found 1.12"),
            (put(["unsupported_fivetran_tables"], None), "shopify: unsupported_fivetran_tables must be a list"),
            (put(["unsupported_fivetran_tables", 0], 7), "shopify: unsupported_fivetran_tables: each entry must be an object"),
            (put(["required_feature_flags"], "none"), "shopify: required_feature_flags must be a list"),
            (put(["required_feature_flags", 0], None), "shopify: required_feature_flags: each entry must be an object"),
            (put(["required_provider_permissions"], []), "shopify: required_provider_permissions must be an object"),
            (put(["known_semantic_differences"], None), "shopify: known_semantic_differences must be a list"),
            (put(["known_semantic_differences", 0], "x"), "shopify: known_semantic_differences: each entry must be an object"),
            (put(["known_semantic_differences", 0, "evidence"], 7), "each evidence must be a string"),
            (replace_package, "packages must be a list of objects"),
            (lambda contract: contract.update(packages=None), "packages must be a list of objects"),
        ]
        for edit, fragment in cases:
            with self.subTest(fragment=fragment):
                result = self.verify_static(edit)
                self.assert_clean_failure(result, fragment)
                self.assertEqual(len(result[1].splitlines()), 1, result[1])

    def test_missing_contract(self):
        with tempfile.TemporaryDirectory() as folder:
            with mock.patch.object(uc, "CONTRACT_PATH", Path(folder) / "absent.json"):
                self.assert_clean_failure(run_main("--verify-static"), "absent.json is missing")

    def test_missing_schema_var(self):
        with tempfile.TemporaryDirectory() as folder:
            project = Path(folder)
            for name in ("packages.yml", "package-lock.yml"):
                (project / name).write_text((uc.PROJECT_DIRS["stripe"] / name).read_text())
            (project / "dbt_project.yml").write_text("name: x\nvars:\n  stripe__using_subscription_history: true\n")
            with mock.patch.dict(uc.PROJECT_DIRS, {"stripe": project}):
                for mode in ("--verify-static", "--verify", "--update"):
                    self.assert_clean_failure(run_main(mode), "dbt_project.yml must set the stripe_schema var")

    def test_missing_database_path(self):
        with tempfile.TemporaryDirectory() as folder:
            environment = {f"{provider.upper()}_DUCKDB": str(Path(folder) / "absent.duckdb") for provider in EXPECTED}
            with mock.patch.object(uc, "INSTALLED_PACKAGE_DIRS", self.installed_packages(folder)), \
                    mock.patch.dict(os.environ, environment):
                self.assert_clean_failure(
                    run_main("--verify"), "KLAVIYO_DUCKDB must name the built klaviyo reporting database"
                )

    def test_missing_duckdb_module(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "some.duckdb"
            path.write_bytes(b"")
            with mock.patch.dict(sys.modules, {"duckdb": None}):
                with self.assertRaisesRegex(uc.ContractError, "need the duckdb Python module"):
                    uc.read_database("klaviyo", str(path), "klaviyo_fivetran", {})

    def test_unreadable_input_file(self):
        with mock.patch.object(uc, "MATRIX_PATH", uc.REPO / "docs" / "absent-matrix.json"):
            self.assert_clean_failure(run_main("--verify-static"), "cannot read docs/absent-matrix.json")


class Identifiers(unittest.TestCase):
    def test_quotes_a_supported_identifier(self):
        self.assertEqual(uc.quote_ident("order"), '"order"')
        self.assertEqual(uc.quote_ident("_fivetran_synced"), '"_fivetran_synced"')
        self.assertEqual(uc.quote_ident("Shopify_Fivetran2"), '"Shopify_Fivetran2"')

    def test_rejects_unsupported_identifiers(self):
        rejected = (
            'foo"bar', "foo;drop", '""', "", " ", "foo bar", " foo", "foo\n", "foo\x00", "foo\tbar",
            "1foo", "foo-bar", "foo.bar", "föö", None, 7,
        )
        for name in rejected:
            with self.subTest(name=name), self.assertRaisesRegex(uc.ContractError, "unsupported SQL identifier"):
                uc.quote_ident(name)


class RustCommentStripping(unittest.TestCase):
    def _topics_for_probes(self, probes_source):
        probes = uc.REPO / uc.PROBES
        real = uc.read_text
        def fake_read(path):
            return probes_source if path == probes else real(path)
        with mock.patch.object(uc, "read_text", side_effect=fake_read):
            return [title for title, *_ in uc.base_discrepancies("shopify")]

    def test_locations_disclosure_respects_comments_and_literals(self):
        arm = '"locations" => "read_locations",'
        wrap = lambda body: f"fn scope(s: &str) -> &str {{\n    match s {{\n        {body}\n        _ => \"read_orders\",\n    }}\n}}\n"
        cases = [
            ("active_arm", wrap(arm), True),
            ("line_comment_delimiters", wrap(f"// /*\n        {arm}\n        // */"), True),
            ("nested_block_comment", wrap(f"/* /* TODO accept read_markets_home */ {arm} */"), False),
            ("string_literal_markers", wrap(f'let _ = "/*";\n        {arm}\n        let _ = "*/";'), True),
            ("char_literal_quote", wrap(f"let _ = '\"';\n        {arm}"), True),
            ("raw_string_fake_arm", wrap('let _ = r#"// "locations" => "read_locations","#;'), False),
            ("raw_c_string_block_open", wrap(f'let _ = cr#"" /*"#;\n        {arm}'), True),
            ("inline_block_comment_in_locations_arm", wrap('"locations" =>/* legacy */ "read_locations",'), True),
            ("raw_string_pattern_arm", wrap('r"locations" => "read_locations",'), True),
            ("alternative_scopes_arm", wrap('"locations" => &["read_locations", "read_markets_home"],'), False),
        ]
        for label, fixture, expected in cases:
            with self.subTest(case=label):
                titles = self._topics_for_probes(fixture)
                if expected:
                    self.assertIn("Locations scope preflight", titles)
                else:
                    self.assertNotIn("Locations scope preflight", titles)

    def test_checkout_disclosure_respects_comments_literals_and_split_arms(self):
        wrap = lambda body: f"fn scope(s: &str) -> &str {{\n    match s {{\n        {body}\n        _ => \"read_orders\",\n    }}\n}}\n"
        cases = [
            (
                "inline_block_comment_and_raw_c_string",
                'let _ = cr#"" /*"#;\n' + wrap('"abandoned_checkouts" | "checkouts" =>/* legacy */ "read_checkouts",'),
                True,
            ),
            (
                "split_checkout_arms",
                wrap('"abandoned_checkouts" => "read_orders",\n        "checkouts" => "read_checkouts",'),
                False,
            ),
            (
                "fixed_orders_scope",
                wrap('"abandoned_checkouts" => "read_orders",'),
                False,
            ),
        ]
        for label, fixture, expected in cases:
            with self.subTest(case=label):
                titles = self._topics_for_probes(fixture)
                if expected:
                    self.assertIn("Abandoned checkout scope preflight", titles)
                else:
                    self.assertNotIn("Abandoned checkout scope preflight", titles)

    def test_guide_negated_read_checkouts_is_not_flagged(self):
        self.assertFalse(
            uc.guide_requires_read_checkouts("Shopify has no `read_checkouts` scope for `abandonedCheckouts`.\n")
        )
        self.assertFalse(
            uc.guide_requires_read_checkouts("Do not grant `read_checkouts`.\n")
        )
        self.assertFalse(
            uc.guide_requires_read_checkouts("Shopify has no\n`read_checkouts` scope.\n")
        )
        self.assertFalse(
            uc.guide_requires_read_checkouts("Do not grant `write_orders` or\n`read_checkouts`.\n")
        )
        self.assertFalse(
            uc.guide_requires_read_checkouts("Shopify does not support\n`read_checkouts`.\n")
        )
        self.assertFalse(
            uc.guide_requires_read_checkouts(
                "Do not grant `write_orders`, `read_checkouts`, or `read_customers`.\n"
            )
        )
        self.assertFalse(
            uc.guide_requires_read_checkouts(
                "If you do not have `write_orders`, `read_products`, or `read_checkouts`, contact support.\n"
            )
        )
        self.assertFalse(
            uc.guide_requires_read_checkouts(
                "If you do not have `write_orders`, `read_checkouts`, or `read_products`, contact support.\n"
            )
        )
        self.assertTrue(
            uc.guide_requires_read_checkouts("| Abandoned checkouts | `read_checkouts` |\n")
        )
        self.assertTrue(
            uc.guide_requires_read_checkouts("Grant `read_checkouts` for abandoned checkouts.\n")
        )
        self.assertTrue(
            uc.guide_requires_read_checkouts(
                "Shopify has no `read_checkouts` scope. Still grant `read_checkouts`.\n"
            )
        )
        self.assertTrue(
            uc.guide_requires_read_checkouts(
                "Do not grant `write_orders`, but grant `read_checkouts`.\n"
            )
        )
        self.assertTrue(
            uc.guide_requires_read_checkouts(
                "- Do not grant `write_orders`\n- Grant `read_checkouts`\n"
            )
        )
        self.assertTrue(
            uc.guide_requires_read_checkouts(
                "Do not grant `read_checkouts`; grant `read_checkouts` for legacy apps.\n"
            )
        )
        self.assertTrue(
            uc.guide_requires_read_checkouts(
                "If you do not have `write_orders`, you must grant `read_checkouts`.\n"
            )
        )
        self.assertTrue(
            uc.guide_requires_read_checkouts(
                "If you do not have `write_orders`, `read_checkouts` is required.\n"
            )
        )


if __name__ == "__main__":
    unittest.main()

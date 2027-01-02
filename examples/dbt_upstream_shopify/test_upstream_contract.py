"""Check the committed upstream dbt contract and the drift its verifier reports."""

import copy
import importlib.util
import sys
import tempfile
import unittest
from pathlib import Path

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
        with self.assertRaisesRegex(SystemExit, "unexpected empty relation klaviyo_fivetran.list"):
            self.read("select 'a', 1 where false")


if __name__ == "__main__":
    unittest.main()

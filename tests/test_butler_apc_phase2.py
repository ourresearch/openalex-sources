import json
import os
import unittest
from collections import Counter, defaultdict
from datetime import date
from decimal import Decimal
from unittest.mock import MagicMock, patch


# Importing db constructs an engine but does not connect.  Keep unit tests
# independent of a developer's local environment.
os.environ.setdefault("DATABASE_URL", "postgresql://invalid.invalid/openalex")

from jobs import butler_apc as apc  # noqa: E402


def reference(*rows):
    """Build the two indexes returned by load_v1_reference for tiny fixtures."""
    by_key = defaultdict(list)
    by_issn = defaultdict(list)
    for reference_id, row in enumerate(rows, start=1):
        ref = {
            "reference_id": reference_id,
            "unique_id": row["unique_id"],
            "publisher_key": apc.normalize_publisher(row["publisher"]),
            "apc_year": row["apc_year"],
            "apc_date": row.get("apc_date"),
            "issns": row.get("issns", []),
            "original_prices": row.get("original_prices", {}),
        }
        key = (ref["unique_id"], ref["apc_year"], ref["publisher_key"])
        by_key[key].append(ref)
        for issn in ref["issns"]:
            by_issn[(ref["apc_year"], ref["publisher_key"], issn)].append(ref)
    return {"by_key": by_key, "by_issn": by_issn, "row_count": len(rows)}


def rates_from_usd_values(year, usd_per_unit):
    """Make a complete transitive currency matrix from USD-per-unit factors."""
    return {
        (year, source, target): usd_per_unit[source] / usd_per_unit[target]
        for source in apc.CURRENCIES
        for target in apc.CURRENCIES
    }


def v2_row(**overrides):
    row = {
        "record_id": "1",
        "unique_id": "100",
        "publisher": "Example Publisher",
        "issn1": "1234-5678",
        "issn2": "",
        "issn_l": "1234-5678",
        "journal": "Example Journal",
        "oa_status": "Gold OA",
        "apc_date": "2019-01-01 00:00:00 UTC",
        "apc_source": "Publisher website",
        "apc_year": "2019",
        "data_version": "1",
    }
    for currency in apc.CURRENCIES:
        key = currency.lower()
        row[f"apc_{key}"] = ""
        row[f"apc_{key}_originalORconverted"] = ""
    row.update(overrides)
    return row


class V1ReferenceResolutionTests(unittest.TestCase):
    def test_issn_fallback_handles_upstream_id_remap(self):
        refs = reference({
            "unique_id": 3868,
            "publisher": "MDPI",
            "apc_year": 2020,
            "issns": ["1234-5678"],
            "original_prices": {"CHF": 1000},
        })
        row = v2_row(unique_id="2474", publisher="MDPI", apc_year="2020")
        currencies, basis = apc.resolve_v1_original_currencies(row, refs)
        self.assertEqual(currencies, {"CHF"})
        self.assertEqual(basis, "v1_reference_issn")

    def test_duplicate_key_uses_original_value_vector(self):
        refs = reference(
            {
                "unique_id": 100,
                "publisher": "Example Publisher",
                "apc_year": 2019,
                "original_prices": {"USD": 1000},
            },
            {
                "unique_id": 100,
                "publisher": "Example Publisher",
                "apc_year": 2019,
                "original_prices": {"USD": 2000, "EUR": 1800},
            },
        )
        row = v2_row(apc_usd="2000", apc_eur="1800")
        currencies, basis = apc.resolve_v1_original_currencies(row, refs)
        self.assertEqual(currencies, {"USD", "EUR"})
        self.assertEqual(basis, "v1_reference_key_value_match")

    def test_unreconciled_reference_fails_closed(self):
        with self.assertRaisesRegex(RuntimeError, "could not reconcile"):
            apc.resolve_v1_original_currencies(v2_row(), reference())


class LegacyConversionInferenceTests(unittest.TestCase):
    def setUp(self):
        # Annual 2019 USD-per-unit factors from the supplied v2 FX matrix.
        self.rates = rates_from_usd_values(2019, {
            "USD": 1.0,
            "EUR": 1.1198337667236917,
            "GBP": 1.276733901970175,
            "JPY": 0.0091756489811084,
            "CHF": 1.0066255179151145,
            "CAD": 0.7537075637850522,
            "AUD": 0.6953557980566871,
        })

    def test_iza_corrected_row_recovers_three_original_currencies(self):
        row = v2_row(
            unique_id="8949",
            apc_usd="1535",
            apc_eur="1250",
            apc_gbp="980",
            apc_jpy="166341.81",
            apc_chf="1515.04",
            apc_cad="2015.76",
            apc_aud="2203.95",
        )
        currencies, basis = apc.infer_corrected_legacy_currencies(
            row, self.rates
        )
        self.assertEqual(currencies, {"USD", "EUR", "GBP"})
        self.assertEqual(basis, "v2_legacy_conversion_inference_confirmed")

    def test_parse_row_uses_inference_when_v1_row_was_unpriced(self):
        row = v2_row(
            unique_id="8949",
            publisher="Springer Nature",
            apc_usd="1535",
            apc_eur="1250",
            apc_gbp="980",
            apc_jpy="166341.81",
            apc_chf="1515.04",
            apc_cad="2015.76",
            apc_aud="2203.95",
        )
        refs = reference({
            "unique_id": 8949,
            "publisher": "Springer Nature",
            "apc_year": 2019,
            "issns": ["1234-5678"],
            "original_prices": {},
        })
        parsed = apc.parse_row_v2(row, refs, self.rates)
        historical = {
            p["currency"]
            for p in json.loads(parsed["prices"])
            if p["historical_original"]
        }
        self.assertEqual(historical, {"USD", "EUR", "GBP"})

    def test_ambiguous_integer_conversions_are_rejected(self):
        equal_rates = {
            (2019, source, target): 1.0
            for source in apc.CURRENCIES
            for target in apc.CURRENCIES
        }
        row = v2_row(**{
            f"apc_{currency.lower()}": "1000"
            for currency in apc.CURRENCIES
        })
        currencies, basis = apc.infer_corrected_legacy_currencies(
            row, equal_rates
        )
        self.assertEqual(currencies, set())
        self.assertEqual(basis, "v2_legacy_conversion_inference_rejected")

    def test_zero_never_claims_local_currency(self):
        row = v2_row(apc_usd="0", apc_eur="0", apc_gbp="0")
        currencies, basis = apc.infer_corrected_legacy_currencies(row, None)
        self.assertEqual(currencies, set())
        self.assertEqual(basis, "v2_legacy_zero_or_unpriced")


class HistoricalPriceTests(unittest.TestCase):
    def test_history_uses_same_winning_row_as_usd_for_year_collision(self):
        def annual_row(order, usd, currency, local):
            return {
                "price_usd": usd,
                "prices": json.dumps([
                    {
                        "currency": currency,
                        "price": local,
                        "original": True,
                        "historical_original": True,
                    },
                ]),
                "apc_year": 2020,
                "apc_order": order,
                "publisher": "Example Publisher",
                "apc_date": f"2020-0{order}-01",
            }

        rows = [
            annual_row(1, 1000, "EUR", 900),
            annual_row(2, 1200, "GBP", 1000),
        ]
        by_year, current, current_prices, historical = apc.build_usd_by_year(
            rows, Counter()
        )
        self.assertEqual(by_year, {"2020": 1200})
        self.assertEqual(current, 1200)
        self.assertEqual(current_prices, [
            {"price": 1000, "currency": "GBP"},
        ])
        self.assertEqual(historical, {
            "2020": [{"price": 1000, "currency": "GBP"}],
        })

    def test_v2_direct_conversion_source_is_historical_not_current(self):
        row = v2_row(
            data_version="2",
            apc_usd="500",
            apc_usd_originalORconverted="converted from AUD",
            apc_aud="735.50",
            apc_aud_originalORconverted="converted from AUD",
        )
        parsed = apc.parse_row_v2(row)
        prices = {p["currency"]: p for p in json.loads(parsed["prices"])}
        self.assertTrue(prices["AUD"]["historical_original"])
        self.assertEqual(
            prices["AUD"]["historical_original_basis"],
            "v2_conversion_source",
        )
        # This is intentionally the pre-phase-2 current-price heuristic.
        self.assertFalse(prices["AUD"]["original"])

    def test_exact_zero_publishes_usd_history_but_preserves_current_prices(self):
        raw_prices = [
            {
                "currency": "USD", "price": 0, "original": True,
                "historical_original": True,
            },
            {
                "currency": "EUR", "price": 0, "original": True,
                "historical_original": True,
            },
        ]
        row = {
            "price_usd": 0,
            "prices": json.dumps(raw_prices),
            "apc_year": 2020,
            "apc_order": None,
            "publisher": "Example Publisher",
            "apc_date": "2020-01-01",
        }
        by_year, current, current_prices, historical = apc.build_usd_by_year(
            [row], Counter()
        )
        self.assertEqual(by_year, {"2020": 0})
        self.assertEqual(current, 0)
        self.assertEqual(current_prices, [
            {"price": 0, "currency": "USD"},
            {"price": 0, "currency": "EUR"},
        ])
        self.assertEqual(historical, {
            "2020": [{"price": 0, "currency": "USD"}],
        })

    def test_fractional_v2_original_is_exact_only_in_historical_output(self):
        row = v2_row(
            data_version="2",
            apc_usd="2887.5",
            apc_usd_originalORconverted="original",
        )
        parsed = apc.parse_row_v2(row)
        _, _, current_prices, historical = apc.build_usd_by_year(
            [parsed], Counter()
        )
        self.assertEqual(current_prices, [
            {"price": 2888, "currency": "USD"},
        ])
        self.assertEqual(historical, {
            "2019": [{"price": 2887.5, "currency": "USD"}],
        })

    def test_fractional_v1_original_retains_exact_historical_price(self):
        row = {
            "unique_id": "5009",
            "Publisher": "Example Publisher",
            "ISSN_1": "1234-5678",
            "ISSN_2": "",
            "Journal": "Example Journal",
            "OA_status": "Gold OA",
            "APC_provided": "yes",
            "APC_order": "1",
            "APC_year": "2019",
            "APC_date": "2019-01-01",
            "APC_source": "Publisher website",
        }
        for currency in apc.CURRENCIES:
            row[f"APC_{currency}"] = ""
            row[f"APC_{currency}-originalORconverted"] = ""
        row["APC_USD"] = "1608.7500"
        row["APC_USD-originalORconverted"] = "original"
        parsed = apc.parse_row(row)
        _, _, current_prices, historical = apc.build_usd_by_year(
            [parsed], Counter()
        )
        self.assertEqual(current_prices, [
            {"price": 1609, "currency": "USD"},
        ])
        self.assertEqual(historical, {
            "2019": [{"price": 1608.75, "currency": "USD"}],
        })

    def test_historical_price_outside_decimal_contract_fails_closed(self):
        for bad_price in (1.23456, float("nan"), 100000000000000.0):
            with self.subTest(bad_price=bad_price):
                with self.assertRaisesRegex(
                    RuntimeError,
                    "historical APC price",
                ):
                    apc._public_historical_prices([{
                        "currency": "USD",
                        "price": bad_price,
                        "historical_original": True,
                    }])

    def test_blank_data_version_never_claims_historical_currency(self):
        row = v2_row(
            data_version="",
            apc_usd="1000",
            apc_usd_originalORconverted="original",
            apc_eur="900",
            apc_eur_originalORconverted="original",
        )
        parsed = apc.parse_row_v2(row)
        prices = json.loads(parsed["prices"])
        self.assertTrue(all(not p["historical_original"] for p in prices))
        self.assertTrue(all(p["original"] for p in prices))


class ApplySafetyTests(unittest.TestCase):
    def test_history_only_carries_local_map_and_dry_run_executes_no_batch(self):
        year = date.today().year - 3
        rows = [{
            "unique_id": 100,
            "journal": "Example Journal",
            "price_usd": 1200,
            "prices": json.dumps([{
                "currency": "EUR",
                "price": 1000,
                "original": True,
                "historical_original": True,
            }]),
            "apc_year": year,
            "apc_order": None,
            "publisher": "Example Publisher",
            "apc_date": f"{year}-01-01",
        }]
        conn = MagicMock()
        with (
            patch.object(apc.engine, "begin") as begin,
            patch.object(apc, "match_rows") as match_rows,
            patch.object(apc.psycopg2.extras, "execute_batch") as execute_batch,
        ):
            begin.return_value.__enter__.return_value = conn
            match_rows.return_value = ({42: rows}, [], Counter())

            apc.apply("butler_v2", rows=rows, dry_run=False)
            execute_batch.assert_called_once()
            sql = execute_batch.call_args.args[1]
            params = execute_batch.call_args.args[2]
            self.assertIn("apc_prices_by_year", sql)
            self.assertNotIn("apc_usd =", sql)
            self.assertEqual(json.loads(params[0]["prices_by_year"]), {
                str(year): [{"price": 1000, "currency": "EUR"}],
            })

            execute_batch.reset_mock()
            match_rows.return_value = ({42: rows}, [], Counter())
            apc.apply("butler_v2", rows=rows, dry_run=True)
            execute_batch.assert_not_called()


if __name__ == "__main__":
    unittest.main()


class CorrectedLayoutTests(unittest.TestCase):
    """Dataverse version 2.0 of the dataset (oxjob #3308): flags trusted, apc_source split."""

    def row(self, **over):
        row = {
            "record_id": "7", "unique_id": "3", "publisher": "ELSEVIER", "issn1": "1234-5679",
            "issn2": "", "issn_l": "", "journal": "J", "oa_status": "Gold OA", "apc_year": "2019",
            "apc_date": "2019-05-01 00:00:00 UTC", "data_version": "1",
            "source_type": "publisher price list", "source_id": "V1F_Elsevier_2019", "source_url": "",
            "apc_usd": "2519.63", "apc_usd_originalORconverted": "converted from EUR",
            "apc_eur": "2250", "apc_eur_originalORconverted": "original",
            "apc_gbp": "1973.5", "apc_gbp_originalORconverted": "converted from EUR",
        }
        row.update(over)
        return row

    def test_legacy_row_uses_the_files_own_flags_without_a_v1_reference(self):
        parsed = apc.parse_row_v2(self.row(), trust_flags=True)
        prices = {p["currency"]: p for p in json.loads(parsed["prices"])}
        self.assertTrue(prices["EUR"]["historical_original"])
        self.assertEqual(prices["EUR"]["historical_original_basis"], "v2_corrected_flag")
        self.assertFalse(prices["USD"]["historical_original"])
        self.assertEqual(parsed["price_usd"], 2519.63)
        self.assertEqual(parsed["apc_source"], "V1F_Elsevier_2019")
        self.assertEqual(parsed["source_data_version"], 1)

    def test_chained_conversion_source_is_not_original(self):
        # GBP -> USD -> AUD: USD is named as AUD's source but is itself converted
        parsed = apc.parse_row_v2(self.row(
            apc_usd="2712.146831", apc_usd_originalORconverted="converted from GBP",
            apc_gbp="2150", apc_gbp_originalORconverted="original",
            apc_aud="4100.5", apc_aud_originalORconverted="converted from USD",
            apc_eur="", apc_eur_originalORconverted=""), trust_flags=True)
        originals = {p["currency"] for p in json.loads(parsed["prices"]) if p["historical_original"]}
        self.assertEqual(originals, {"GBP"})
        by_year, usd, _, prices_by_year = apc.build_usd_by_year(
            [dict(parsed, prices=json.loads(parsed["prices"]))], Counter())
        self.assertEqual((by_year, usd), ({"2019": 2712}, 2712))
        self.assertEqual(prices_by_year, {"2019": [{"price": 2150, "currency": "GBP"}]})

    def test_self_sourced_cell_is_original(self):
        parsed = apc.parse_row_v2(self.row(
            apc_aud="3000", apc_aud_originalORconverted="converted from AUD"), trust_flags=True)
        prices = {p["currency"]: p for p in json.loads(parsed["prices"])}
        self.assertTrue(prices["AUD"]["historical_original"])

    def test_parse_file_detects_the_corrected_layout(self):
        import tempfile
        columns = list(self.row())
        with tempfile.NamedTemporaryFile("w", suffix=".tab", delete=False) as f:
            f.write("\t".join(columns) + "\n")
            f.write("\t".join(self.row()[c] for c in columns) + "\n")
        try:
            with patch.object(apc, "MIN_ROWS_V2", 1):
                rows = apc.parse_file(f.name, "butler_v2-dataverse-2.0")   # no reference files
        finally:
            os.unlink(f.name)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["dataset_version"], "butler_v2-dataverse-2.0")

    def test_first_v2_layout_still_requires_the_v1_reference(self):
        import tempfile
        row = self.row()
        for c in ("source_type", "source_id", "source_url"):
            row.pop(c)
        row["apc_source"] = "publisher price list"
        with tempfile.NamedTemporaryFile("w", suffix=".csv", delete=False) as f:
            f.write(",".join(row) + "\n" + ",".join(row.values()) + "\n")
        try:
            with self.assertRaisesRegex(RuntimeError, "requires --v1-reference-file"):
                apc.parse_file(f.name, "butler_v2")
        finally:
            os.unlink(f.name)


class DeltaMergeTests(unittest.TestCase):
    """Three-way merge: base load / new version / registry (oxjob #3308)."""

    def out(self, by_year, usd=None, prices=None, prices_by_year=None, stale=False):
        latest = by_year[max(by_year)]
        return {"apc_usd_by_year": by_year, "apc_prices_by_year": prices_by_year,
                "apc_usd": latest if usd is None else usd,
                "apc_prices": prices or [{"price": latest, "currency": "USD"}], "stale": stale}

    def registry(self, out, **over):
        cur = {f: out[f] for f in apc.GOLD_FIELDS}
        cur.update(over)
        return cur

    def test_untouched_registry_takes_the_new_version(self):
        base = self.out({"2019": 3000, "2025": 2680})
        new = self.out({"2019": 3360, "2025": 2680})
        after, conflicts = apc.merge_source(self.registry(base), base, new)
        self.assertEqual(after["apc_usd_by_year"], {"2019": 3360, "2025": 2680})
        self.assertEqual(after["apc_usd"], 2680)
        self.assertEqual(conflicts, [])

    def test_registry_correction_survives_and_is_reported(self):
        base = self.out({"2022": 3385, "2025": 3590})
        new = self.out({"2022": 3400, "2025": 3590})
        # oxjob #1855 style fix: the journal charges nothing, written after the last load
        cur = self.registry(base, apc_usd_by_year={"2022": 0, "2025": 0}, apc_usd=0,
                            apc_prices=[{"price": 0, "currency": "USD"}])
        after, conflicts = apc.merge_source(cur, base, new)
        self.assertEqual(after["apc_usd_by_year"], {"2022": 0, "2025": 0})
        self.assertEqual(after["apc_usd"], 0)
        self.assertEqual([(c["field"], c.get("year")) for c in conflicts], [("apc_usd_by_year", "2022")])

    def test_current_price_set_from_a_2026_list_is_kept_when_the_dataset_changes_2025(self):
        base = self.out({"2024": 2500, "2025": 2600})
        new = self.out({"2024": 2500, "2025": 2650})
        cur = self.registry(base, apc_usd=2800, apc_prices=[{"price": 2800, "currency": "USD"}])
        after, conflicts = apc.merge_source(cur, base, new)
        self.assertEqual(after["apc_usd_by_year"]["2025"], 2650)        # history follows the dataset
        self.assertEqual(after["apc_usd"], 2800)                        # today's price stays curated
        self.assertEqual(conflicts[0]["field"], "apc_usd+apc_prices")

    def test_year_added_by_hand_is_kept_and_a_withdrawn_year_is_removed(self):
        base = self.out({"2021": 100, "2022": 110})
        new = self.out({"2022": 110})
        cur = self.registry(base, apc_usd_by_year={"2015": 50, "2021": 100, "2022": 110})
        after, conflicts = apc.merge_source(cur, base, new)
        self.assertEqual(after["apc_usd_by_year"], {"2015": 50, "2022": 110})
        self.assertEqual(conflicts, [])

    def test_number_form_and_price_order_are_not_changes(self):
        base = self.out({"2025": 2680}, prices=[{"price": 2680, "currency": "USD"},
                                                {"price": 2440, "currency": "EUR"}])
        cur = self.registry(base, apc_usd=Decimal("2680"), apc_usd_by_year={"2025": 2680.0},
                            apc_prices=[{"price": 2440, "currency": "EUR"},
                                        {"price": 2680.0, "currency": "USD"}])
        after, conflicts = apc.merge_source(cur, base, dict(base))
        self.assertEqual(conflicts, [])
        self.assertTrue(all(apc._same(after[f], cur[f]) for f in apc.GOLD_FIELDS))

    def test_history_only_source_never_gets_a_current_price(self):
        base = self.out({"2019": 100, "2020": 100}, stale=True)
        new = self.out({"2019": 120, "2020": 100}, stale=True)
        cur = self.registry(base, apc_usd=None, apc_prices=None)
        after, conflicts = apc.merge_source(cur, base, new)
        self.assertEqual(after["apc_usd_by_year"]["2019"], 120)
        self.assertIsNone(after["apc_usd"])

    def test_newly_covered_source_fills_only_empty_fields(self):
        new = self.out({"2025": 900})
        empty = {f: None for f in apc.GOLD_FIELDS}
        after, _ = apc.merge_source(empty, None, new)
        self.assertEqual((after["apc_usd"], after["apc_usd_by_year"]), (900, {"2025": 900}))
        curated = dict(empty, apc_usd=500, apc_prices=[{"price": 500, "currency": "USD"}])
        after, conflicts = apc.merge_source(curated, None, new)
        self.assertEqual(after["apc_usd"], 500)
        self.assertEqual(conflicts[0]["field"], "apc_usd+apc_prices")

    def test_revert_restores_only_fields_still_as_written(self):
        receipt = {"changes": [
            {"id": 1, "before": {"apc_usd": 100}, "after": {"apc_usd": 150}},
            {"id": 2, "before": {"apc_usd": 200}, "after": {"apc_usd": 250}},
        ]}
        conn = MagicMock()
        row = lambda **kw: MagicMock(id=kw["id"], _mapping=kw)
        conn.execute.return_value = [
            row(id=1, apc_usd=150, apc_usd_by_year=None, apc_prices_by_year=None, apc_prices=None),
            row(id=2, apc_usd=999, apc_usd_by_year=None, apc_prices_by_year=None, apc_prices=None),
        ]
        counts = apc.revert_delta(conn, receipt)
        self.assertEqual(counts, {"sources_reverted": 1, "fields_changed_since_kept": 1})
        writes = [c for c in conn.execute.call_args_list if "UPDATE sources" in str(c.args[0])]
        self.assertEqual(len(writes), 1)
        self.assertEqual(writes[0].args[1], {"id": 1, "apc_usd": 100})

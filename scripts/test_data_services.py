from contextlib import redirect_stdout
import csv
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

from brain_viewer import brain_cli
from brain_viewer import cli_services as svc


class DataServices(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def test_backtest_list_counts_records_with_multiline_formulas(self):
        path = self.root / "multiline.csv"
        formula = 'a = ts_mean(close, 5);\r\nrank(a) // "signal"'
        with path.open("w", encoding="utf-8-sig", newline="") as fh:
            writer = csv.writer(fh)
            writer.writerow(["code", "sharpe"])
            writer.writerow([formula, 2])
        [item] = svc.backtest_list(self.root)
        detail = svc.backtest_show(path.name, data_dir=self.root)
        self.assertEqual(item["rows"], 1)
        self.assertEqual(item["rows"], detail["rows"])
        self.assertEqual(detail["head"][0]["code"], formula)

    def test_backtest_list_handles_empty_files_blank_lines_and_unreadable_csv(self):
        files = {
            "empty.csv": b"",
            "header.csv": b"code,sharpe\n",
            "blank.csv": b"\n \t\n",
            "records.csv": b'\ncode,sharpe\n\nx,1\n  \n,\n"y\nz",2\n',
            "unreadable.csv": b"code\n\xff\n",
        }
        for name, data in files.items():
            (self.root / name).write_bytes(data)
        self.assertEqual({item["file"]: item["rows"] for item in svc.backtest_list(self.root)}, {
            "empty.csv": 0, "header.csv": 0, "blank.csv": 0, "records.csv": 3, "unreadable.csv": -1,
        })
        self.assertEqual(svc.backtest_show("records.csv", data_dir=self.root)["rows"], 3)

    def test_tied_backtests_receive_equal_scores_in_either_order(self):
        path = self.root / "same.csv"
        for codes in (["a", "b", "c"], ["c", "b", "a"]):
            with self.subTest(codes=codes):
                path.write_text("code,sharpe\n" + "".join(f"{code},2\n" for code in codes))
                scores = svc.backtest_score(str(path)).set_index("code")["composite_score"]
                self.assertEqual(set(scores.index), set(codes))
                self.assertEqual(scores.nunique(), 1, scores.to_dict())

    def test_top_n_preserves_csv_order_among_equal_scores(self):
        path = self.root / "top.csv"
        path.write_text("code,sharpe\n" + "".join(f"x{i},{2 if i % 4 == 0 else 1}\n" for i in range(20)))
        top = svc.backtest_score(str(path), top_n=2)
        self.assertEqual(top["code"].tolist(), ["x0", "x4"])
        self.assertEqual(top["composite_score"].tolist(), [0.4, 0.4])

    def test_zero_turnover_scores_as_zero_not_missing(self):
        for value in (0, 0.0, "0"):
            self.assertEqual(svc._compute_composite_score({"turnover": value}), 0.066667)
        for row in ({}, {"turnover": None}, {"turnover": ""}):
            self.assertEqual(svc._compute_composite_score(row), 0.0)
        path = self.root / "scores.csv"
        path.write_text("code,turnover\nslow,30\nzero,0\n")
        self.assertEqual(svc.backtest_score(str(path))["code"].tolist(), ["zero", "slow"])

    def test_numeric_pass_count_matches_csv_scoring_and_filtering(self):
        path = self.root / "scores.csv"
        path.write_text("code,passed,sharpe\nx,1,2\ny,0,2\n")
        self.assertEqual(svc.backtest_score(str(path))["composite_score"].tolist(), [0.44, 0.4])
        self.assertEqual(svc.backtest_filter(str(path), passed_only=True)["code"].tolist(), ["x"])
        self.assertEqual(svc.backtest_show(str(path))["summary"]["pass_rate"], 0.5)
        for value in (1, "1", "PASS"):
            self.assertEqual(svc._compute_composite_score(dict(passed=value, sharpe=2)), 0.44)

    def test_csv_scope_applies_to_show_search_list_and_export(self):
        (self.root / "mixed_fields_formatted.csv").write_text(
            "Field,Region,Delay,Universe\n"
            "price,USA,0,TOP500\nother,USA,1,TOP500\nsmall,USA,0,TOP100\n"
            "overseas,ASI,0,TOP500\nunknown,USA,,TOP500\n"
        )
        scope = dict(datasets_dir=str(self.root), region="usa", delay=0, universe="top500")
        self.assertEqual(svc.datasets_show("mixed", **scope)["Field"].tolist(), ["price"])
        self.assertEqual([r["field"] for r in svc.datasets_search("", **scope)], ["price"])
        self.assertEqual([r["rows"] for r in svc.datasets_list(**scope)], [1])
        path = self.root / "fields.csv"
        self.assertEqual(svc.datasets_export_fields("mixed", str(path), **scope)["rows"], 1)
        with path.open(newline="") as fh:
            self.assertEqual([r["Field"] for r in csv.DictReader(fh)], ["price"])

    def test_csv_missing_scope_column_only_excluded_for_explicit_filters(self):
        (self.root / "legacy_fields_formatted.csv").write_text("Field,Region\nx,USA\n")
        path = self.root / "out.csv"
        self.assertEqual([r["field"] for r in svc.datasets_search("x", self.root)], ["x"])
        self.assertEqual(svc.datasets_search("absent", self.root), [])
        self.assertEqual(svc.datasets_show("legacy", self.root, region="USA")["Field"].tolist(), ["x"])
        for scope in (dict(region="ASI"), dict(universe="TOP500"), dict(delay=0)):
            with self.subTest(scope=scope):
                self.assertIsNone(svc.datasets_show("legacy", self.root, **scope))
                self.assertEqual(svc.datasets_list(self.root, **scope), [])
                self.assertEqual(svc.datasets_search("x", self.root, **scope), [])
                result = svc.datasets_export_fields("legacy", str(path), self.root, **scope)
                self.assertEqual(result["status"], "error")
                self.assertFalse(path.exists())

    def test_backtest_export_requires_output_and_writes_the_requested_file(self):
        source = self.root / "input.csv"
        source.write_text("code,sharpe\nrank(close),2\n")
        argv = ["brain_cli.py", "backtest", "export", str(source), "--json"]
        with patch.object(brain_cli, "_JSON_MODE", False):
            with patch.object(sys, "argv", argv), redirect_stdout(io.StringIO()) as out:
                with self.assertRaises(SystemExit) as failure:
                    brain_cli.main()
            self.assertEqual(failure.exception.code, 2)
            error = json.loads(out.getvalue())
            self.assertFalse(error["ok"])
            self.assertIn("--output", error["errors"][0]["message"])
            target = self.root / "result.json"
            options = ["--output", str(target), "--format", "json"]
            with patch.object(sys, "argv", argv + options), redirect_stdout(io.StringIO()) as out:
                brain_cli.main()
            self.assertTrue(json.loads(out.getvalue())["ok"])
            self.assertEqual(json.loads(target.read_text()), [{"code": "rank(close)", "sharpe": 2}])
        self.assertEqual(svc.backtest_export(str(source), None)["status"], "error")
        self.assertEqual(source.read_text(), "code,sharpe\nrank(close),2\n")

    def test_template_save_rejects_default_names_before_writing(self):
        name = "[Default] Basic rank"
        directory = self.root / "templates"
        original = svc.templates_show(name, directory)
        self.assertEqual(svc.templates_save(name, "x", templates_dir=directory)["status"], "error")
        self.assertEqual(svc.templates_show(name, directory), original)
        self.assertFalse(directory.exists())
        self.assertEqual(svc.templates_save("custom", "y", templates_dir=directory)["status"], "created")
        self.assertEqual(svc.templates_show("custom", directory)["code"], "y")
        self.assertEqual(svc.templates_delete("custom", directory)["status"], "deleted")
        self.assertFalse(list(directory.glob("*.json")))

    def test_filtered_total_and_export_after_source_deletion(self):
        path = self.root / "results.csv"
        path.write_text("code,sharpe\nx,1\ny,2\nz,3\n")
        argv = ["brain_cli.py", "backtest", "filter", str(path), "--sharpe-min", "2", "--json"]
        with patch.object(sys, "argv", argv), patch.object(brain_cli, "_JSON_MODE", False), \
                redirect_stdout(io.StringIO()) as out:
            brain_cli.main()
        data = json.loads(out.getvalue())["data"]
        self.assertEqual(data["total"], 2)
        self.assertEqual([r["code"] for r in data["rows"]], ["y", "z"])
        path.unlink()
        target = self.root / "stale.csv"
        self.assertEqual(svc.backtest_export(str(path), str(target))["status"], "error")
        self.assertFalse(target.exists())

    def test_diversity_respects_top_limit_from_first_row(self):
        path = self.root / "ranking.csv"
        path.write_text("code,sharpe\nfoo,2\nbar,1\nbaz,0\n")
        for limit, expected in ((1, ["foo"]), (2, ["foo", "bar"]), (0, [])):
            self.assertEqual(svc.backtest_diversity_filter(str(path), top_n=limit)["code"].tolist(), expected)
        path.write_text("sharpe\n2\n1\n")
        self.assertEqual(len(svc.backtest_diversity_filter(str(path), top_n=1)), 1)

    def test_pnl_csv_projects_dictionary_records_in_schema_order(self):
        path = self.root / "pnl.csv"
        payload = {
            "schema": {"properties": [{"name": "date"}, {"name": "pnl"}]},
            "records": [{"pnl": 0, "date": "A", "extra": 2}, ["B", 1.5], {"date": "C"}],
        }
        with patch.object(svc, "ALPHA_PNL_DIR", str(self.root)):
            svc._write_alpha_pnl_payload("test", payload, output_path=str(path), output_format="csv")
        with path.open(newline="") as fh:
            self.assertEqual(list(csv.reader(fh)), [["date", "pnl"], ["A", "0"], ["B", "1.5"], ["C", ""]])

import unittest

from brain_viewer import cli_services as svc


class FormulaGeneration(unittest.TestCase):
    def test_multiple_statements_keep_live_assignment_in_preview_and_evolution(self):
        template = "a=close; b={field};\nrank(b)"
        pools = {"field": ["open"]}
        for generate in (svc.generate_preview, svc.evolution_run):
            with self.subTest(generate=generate.__name__):
                [result] = generate(template, pools)
                self.assertEqual(result["code"], "a=close; b=open;\nrank(b)")

    def test_preserve_formulas_without_clear_assignment_boundaries(self):
        for formula in ("unused = rank(\nclose\n);\nopen",
                        "a = close;\nb = a;\nb = rank(b);\nb",
                        "a = close;\nb = open;\na == b"):
            with self.subTest(formula=formula):
                self.assertEqual(svc._eliminate_dead_code(formula), formula)

    def test_simple_unused_assignment_still_removed(self):
        template = "unused = volume;\na = {field};\nb = rank(a);\nrank(b)"
        [result] = svc.generate_preview(template, {"field": ["close"]})
        self.assertEqual(result["code"], "a = close;\nb = rank(a);\nrank(b)")

    def test_assignments_only_keep_last_result_and_its_dependencies(self):
        formula = "a = close;\nunused = volume;\nb = rank(a);\nresult = b + 1;"
        self.assertEqual(svc._eliminate_dead_code(formula), "a = close;\nb = rank(a);\nresult = b + 1;")
        self.assertEqual(svc._eliminate_dead_code("a = close;\n1"), "1")

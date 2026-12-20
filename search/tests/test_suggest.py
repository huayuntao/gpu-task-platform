"""python -m unittest discover -s search/tests（要装 Optuna）"""
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import suggest as s  # noqa: E402

s.optuna.logging.set_verbosity(s.optuna.logging.ERROR)
SPACE = {"width": {"values": [8, 16, 32]}, "depth": {"min": 1, "max": 6, "int": True, "log": False},
         "lr": {"min": 0.0001, "max": 0.1, "int": False, "log": True}}
COST = [sys.executable, "-c", "import sys; print('{\"params_k\": %d}' % (int(sys.argv[1]) * int(sys.argv[2])))", "{width}", "{depth}"]


def request(**changes):
    return {"baseline": {"width": 16, "depth": 2, "lr": 0.002, "epochs": 5}, "space": SPACE, "goal": "max", "count": 3,
            "seed": 1, "estimate": None, "minRatio": None, "maxRatio": None, "history": [], **changes}


def row(status, width, depth, lr, value=None, step=None, step_value=None):
    return {"status": status, "params": {"width": width, "depth": depth, "lr": lr, "epochs": 5}, "value": value,
            "step": step, "stepValue": step_value}


class SuggestTest(unittest.TestCase):
    def test_values_stay_inside_the_space_and_input_decides_output(self):
        first, again, other = s.suggest(request(count=40)), s.suggest(request(count=40)), s.suggest(request(count=40, seed=2))
        self.assertEqual(first, again)
        self.assertNotEqual(first, other)
        self.assertEqual(len({str(g["params"]) for g in first}), 40)
        for p in (g["params"] for g in first):
            self.assertIn(p["width"], [8, 16, 32])
            self.assertTrue(1 <= p["depth"] <= 6 and isinstance(p["depth"], int))
            self.assertTrue(0.0001 <= p["lr"] <= 0.1)

    def test_history_of_every_status_is_accepted(self):
        rows = [row("SUCCESS", 8, 1, 0.01, 30.0, 5, 30.0), row("SUCCESS", 8, 2, 0.01), row("PRUNED", 8, 1, 0.02, None, 3, 20.1),
                row("PRUNED", 8, 1, 0.03), row("SKIPPED", 32, 6, 0.01), row("FAILED", 8, 3, 0.01), row("CANCELLED", 8, 4, 0.01),
                row("RUNNING", 8, 5, 0.01), row("WAITING", 8, 6, 0.01)]
        self.assertEqual(len(s.suggest(request(history=rows))), 3)

    def test_learns_from_history(self):
        """depth 越大越好时，推荐应该偏向大的；前 10 组是随机的，所以要给够历史。"""
        rows = [row("SUCCESS", w, d, lr, d + lr) for w in (8, 16, 32) for d in range(1, 7) for lr in (0.001, 0.01)]
        picked = [g["params"]["depth"] for g in s.suggest(request(history=rows, count=12))]
        self.assertGreater(sum(picked) / len(picked), 4)

    def test_over_limit_is_skipped_with_a_reason(self):
        groups = s.suggest(request(count=5, estimate=COST, minRatio=0.5, maxRatio=1.2))       # 基准是 32
        ok = [g for g in groups if not g["skipped"]]
        self.assertEqual(len(ok), 5)
        for g in groups:
            ratio = g["params"]["width"] * g["params"]["depth"] / 32
            self.assertEqual(g["skipped"] is None, 0.5 <= ratio <= 1.2, g)
        self.assertTrue(any("倍" in (g["skipped"] or "") for g in groups))

    def test_stops_when_every_combination_was_tried(self):
        small = {"width": {"values": [8, 16]}, "depth": {"min": 1, "max": 2, "int": True, "log": False}}
        tried = [row("SUCCESS", 16, 2, 0.002, 1.0), row("FAILED", 8, 1, 0.002)]
        groups = s.suggest(request(space=small, history=tried, count=5))
        self.assertEqual(sorted((g["params"]["width"], g["params"]["depth"]) for g in groups), [(8, 2), (16, 1)])


if __name__ == "__main__":
    unittest.main()

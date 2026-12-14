import ast
import os
import unittest

HERE = os.path.dirname(__file__)

# Functions that start a llama-server on a GPU. Every call to them from the
# orchestration must run inside run_holding, so the card's miner stays off;
# an unheld memory probe let the 4090 mine beside a 22 GB load (2026-11-19).
GPU_LOADS = {"memory_probe", "run_config", "confirm_flash_attn_probe", "measure_speckv"}
# Workers already run inside run_holding (run_continuously and the confirm
# executors submit them through it), so calls inside them are held.
HELD_WORKERS = {"execute", "execute_adaptive", "confirm", "probe"}


class CalibrationHoldTests(unittest.TestCase):
    def test_every_gpu_load_runs_inside_a_card_hold(self):
        with open(os.path.join(HERE, "vram-llama-quickcal"), encoding="utf-8") as f:
            tree = ast.parse(f.read())
        main = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "main")
        unheld = []

        def visit(node, inside):
            if isinstance(node, ast.FunctionDef):
                inside = inside or node.name in HELD_WORKERS
            if isinstance(node, ast.Call):
                name = getattr(node.func, "id", getattr(node.func, "attr", ""))
                if name in GPU_LOADS and not inside:
                    unheld.append((name, node.lineno))
                if name == "run_holding":
                    for arg in node.args[1:]:
                        if not (isinstance(arg, ast.Name) and arg.id in GPU_LOADS | HELD_WORKERS):
                            visit(arg, inside)
                    return
            for child in ast.iter_child_nodes(node):
                visit(child, inside)

        visit(main, False)
        self.assertEqual(unheld, [], "GPU loads outside run_holding: %s" % unheld)

    def test_workers_are_submitted_through_run_holding(self):
        with open(os.path.join(HERE, "vram-llama-quickcal"), encoding="utf-8") as f:
            source = f.read()
        self.assertIn("pool.submit(run_holding,", source)
        self.assertEqual(source.count("executor.submit(run_holding,"), source.count("executor.submit("))


if __name__ == "__main__":
    unittest.main()

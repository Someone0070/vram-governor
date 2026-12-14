import ast
import json
import os
import types
import unittest

HERE = os.path.dirname(__file__)


def load_functions(filename, names):
    path = os.path.join(HERE, filename)
    with open(path, encoding="utf-8") as stream:
        tree = ast.parse(stream.read())
    module = types.ModuleType("reservation_test")
    module.os = os
    module.json = json
    body = [node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name in names]
    exec(compile(ast.fix_missing_locations(ast.Module(body=body, type_ignores=[])), path, "exec"), module.__dict__)
    return module


class CardReservationTests(unittest.TestCase):
    def test_quickcal_filters_reserved_cards_and_reads_previous_copy(self):
        quickcal = load_functions("vram-llama-quickcal", {"reservation_snapshot", "filter_reserved_cards"})
        with tempfile_directory() as root:
            path = os.path.join(root, "card-reservations.json")
            with open(path + ".previous", "w", encoding="utf-8") as stream:
                json.dump({"cards": {"gpu4": "mining", "gpu14": "llm"}}, stream)
            with open(path, "w", encoding="utf-8") as stream:
                stream.write("incomplete")
            reservations = quickcal.reservation_snapshot(path)
            available, skipped = quickcal.filter_reserved_cards(
                [("CUDA4", 24), ("CUDA14", 24)], {"CUDA4": "gpu4", "CUDA14": "gpu14"}, reservations
            )
            self.assertEqual(available, [("CUDA14", 24)])
            self.assertEqual(skipped, [("gpu4", "mining")])

    def test_calrun_refuses_an_explicit_reserved_card(self):
        calrun = load_functions("vram-llama-calrun", {"reject_reserved_cards"})
        with tempfile_directory() as root:
            path = os.path.join(root, "card-reservations.json")
            with open(path, "w", encoding="utf-8") as stream:
                json.dump({"cards": {"gpu4": "mining"}}, stream)
            with self.assertRaisesRegex(RuntimeError, "gpu4 is reserved for mining"):
                calrun.reject_reserved_cards({"accelerator_ids": ["node-gpu4"]}, path)


from contextlib import contextmanager
import tempfile


@contextmanager
def tempfile_directory():
    with tempfile.TemporaryDirectory() as directory:
        yield directory


if __name__ == "__main__":
    unittest.main()

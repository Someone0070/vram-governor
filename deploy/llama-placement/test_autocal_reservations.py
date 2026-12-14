import os
import unittest

HERE = os.path.dirname(__file__)
AUTOCAL = os.path.join(HERE, "vram-llama-autocal")


class AutocalReservationTests(unittest.TestCase):
    def test_reserved_card_skips_autocal_and_exit_trap_removes_fence(self):
        with open(AUTOCAL, encoding="utf-8") as stream:
            source = stream.read()
        self.assertIn('trap cleanup EXIT', source)
        self.assertIn('reserved cards present; skipping autocal', source)
        cleanup = source.split('cleanup() {', 1)[1].split('\n}', 1)[0]
        self.assertIn('rm -f "$MAINTENANCE" "$MAINTENANCE.ack"', cleanup)
        self.assertLess(source.index('trap cleanup EXIT'), source.index('reserved cards present; skipping autocal'))


if __name__ == "__main__":
    unittest.main()

import tempfile
import unittest
from pathlib import Path
from boards import BoardState


class BoardStateTests(unittest.TestCase):
    def test_failed_first_fetch_does_not_seed_source(self):
        with tempfile.TemporaryDirectory() as directory:
            state = BoardState(Path(directory) / 'seen.sqlite')
            self.assertFalse(state.seeded('source'))
            state.finish('source', False, err='temporary failure')
            self.assertFalse(state.seeded('source'))
            state.finish('source', True, count=1, seed=True)
            self.assertTrue(state.seeded('source'))
            state.finish('source', False, err='temporary failure')
            self.assertTrue(state.seeded('source'))
            state.db.close()


if __name__ == '__main__':
    unittest.main()

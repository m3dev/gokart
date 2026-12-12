import unittest

import gokart
import gokart.info


class TestInfo(unittest.TestCase):
    def test_make_tree_info_is_removed(self):
        self.assertFalse(hasattr(gokart.info, 'make_tree_info'))
        self.assertFalse(hasattr(gokart, 'make_tree_info'))
        self.assertNotIn('make_tree_info', gokart.__all__)

    def test_tree_info_is_exported(self):
        self.assertIs(gokart.tree_info, gokart.info.tree_info)
        self.assertIn('tree_info', gokart.__all__)


if __name__ == '__main__':
    unittest.main()

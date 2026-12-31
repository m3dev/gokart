import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


class UnicodeCheckTest(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.git('init', '-q')

    def git(self, *args):
        subprocess.run(['git', *args], cwd=self.root, check=True)

    def scan(self, expected=1, *, stage=True):
        if stage:
            self.git('add', '-A')
        script = Path(__file__).resolve().with_name('check_unicode.py')
        result = subprocess.run([sys.executable, '-I', script], cwd=self.root, check=False, capture_output=True, text=True)
        self.assertEqual(result.returncode, expected, result.stderr)
        return result.stderr

    def test_allowed(self):
        (self.root / '日本語\n\t').write_text(' \t\r\n\u00a0\u3000日本語', encoding='utf-8')
        (self.root / 'link').symlink_to('missing')
        self.scan(0)

    def test_content(self):
        chars = '\u00ad\u200b\u202e\ufeff\u034f\u115f\u1160\u3164\uffa0\u180b\u180d\u180e\u180f\ufe00\ufe0f\U000e0000\U000e007f\U000e0100\U000e01ef'
        (self.root / 'file').write_text('first\r\n文' + chars, encoding='utf-8')
        output = self.scan()
        for column, char in enumerate(chars, 2):
            self.assertIn(f"'file':2:{column}: U+{ord(char):04X}", output)

    def test_private_use(self):
        chars = '\ue000\uf000\uf8ff\U000f0000\U000f8000\U000ffffd\U00100000\U00108000\U0010fffd'
        (self.root / chars).write_text(chars, encoding='utf-8')
        output = self.scan().splitlines()
        for column, char in enumerate(chars, 1):
            location = f'{chars!a}:1:{column}: U+{ord(char):04X}'
            self.assertIn(f'path {location}', output)
            self.assertIn(location, output)

    def test_outside_private_use(self):
        chars = 'A文\ud7ff\uf900\U000effff\U000ffffe\U000fffff\U0010fffe'
        (self.root / chars).write_text(chars, encoding='utf-8')
        self.scan(0)

    def test_path_and_link(self):
        (self.root / 'a\n\t\u200d').symlink_to('x\ufe0f')
        output = self.scan()
        self.assertIn(r"path 'a\n\t\u200d':2:2: U+200D", output)
        self.assertIn(r"'a\n\t\u200d':1:2: U+FE0F", output)
        self.assertEqual(len(output.splitlines()), 2)

    def test_invalid_utf8(self):
        (self.root / 'bad\udcff').write_bytes(b'\xff')
        output = self.scan()
        self.assertEqual(output.count('invalid UTF-8'), 2)
        self.assertTrue(output.isascii())

    def test_missing_blob(self):
        self.git('update-index', '--add', '--cacheinfo', '100644', '1' * 40, 'missing')
        self.assertIn("'missing': cannot read blob", self.scan(stage=False))


if __name__ == '__main__':
    unittest.main()

from pathlib import Path
from typing import Final

CONFIG_DIR: Final[Path] = Path(__file__).parent.resolve()
TEST_CONFIG_INI: Final[Path] = CONFIG_DIR / 'test_config.ini'

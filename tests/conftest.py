import shutil
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "tests"))


@pytest.fixture(scope="session")
def spark():
    """One local Spark session for all tests; skipped where Java is missing."""
    if shutil.which("java") is None:
        pytest.skip("Spark tests need Java 17 or later")
    from retailpulse.spark import session

    s = session("retailpulse-tests", memory="1g", cores=2)
    yield s
    s.stop()

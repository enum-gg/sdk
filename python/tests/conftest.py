from collections.abc import Iterator
from dataclasses import asdict
from pathlib import Path

import pytest

from enum_gg._timing import Timing, timing


@pytest.fixture(autouse=True)
def _quick() -> Iterator[None]:
    """A test may change the timing, and starts with short waits."""
    timing.first_wait = 0.1
    yield
    for name, value in asdict(Timing()).items():
        setattr(timing, name, value)


@pytest.fixture
def examples() -> Path:
    """The answers and events the API's own documents show."""
    path = Path(__file__).parents[3] / "pkg/publicapi/spec/examples"
    if not path.is_dir():
        pytest.skip("the documents of the API are not here")
    return path

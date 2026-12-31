import sys

import pytest
from nexus_connector_core.native.process.preflight import containment_preflight


@pytest.fixture(scope='session')
def macos_containment():
    return containment_preflight() if sys.platform == 'darwin' else None


@pytest.fixture(autouse=True)
def answer_the_macos_check(macos_containment, monkeypatch):
    """On macOS, Core asks launchd which session this is. A test that forbids every
    process means the harnesses, so it gets the answer that was read before."""
    if macos_containment is not None:
        monkeypatch.setattr('nexus_connector_core.availability.containment_preflight',
                            lambda **_: dict(macos_containment))

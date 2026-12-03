import pytest
from fastapi.testclient import TestClient

from streamforge.api import create_app
from streamforge.broker import Broker


@pytest.fixture
def broker(tmp_path):
    b = Broker(tmp_path / "data")
    yield b
    b.close()


@pytest.fixture
def client(broker):
    with TestClient(create_app(broker, seed_demo=False)) as c:
        yield c

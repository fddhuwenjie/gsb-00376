"""Pytest fixtures shared across the backend test suite.

Tests run against an isolated temporary SQLite database (never the
development ``crdt_editor.db``).  ``CRDT_DB_PATH`` is set before any
application module is imported.  Each test uses a unique document id, so
no cross-test cleanup is required; the in-memory document manager is reset
between tests for good measure.
"""
import os
import tempfile

import pytest

_TMP_DB = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
_TMP_DB.close()
os.environ["CRDT_DB_PATH"] = _TMP_DB.name


@pytest.fixture(autouse=True)
def _reset_manager():
    from main import manager
    manager.docs.clear()
    manager.connections.clear()
    manager.actor_epochs.clear()
    manager.ack_frontier.clear()
    yield

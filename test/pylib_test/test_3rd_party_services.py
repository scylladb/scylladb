#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
import logging

import pytest

from test.pylib import runner
from test.pylib.artifact_registry import ArtifactRegistry


def test_services_are_stopped_if_a_later_one_fails_to_start(monkeypatch, tmp_path):
    """A service which fails to start must not leave the ones before it running (SCYLLADB-7522)."""
    class TestArtifacts(ArtifactRegistry):
        pass

    class FailingS3Mock:
        def __init__(self, **kwargs):
            pass

        async def start(self):
            raise RuntimeError("no container")

    stopped = []
    TestArtifacts.init()
    monkeypatch.setattr(runner, "artifacts", TestArtifacts)
    monkeypatch.setattr(runner, "start_ldap", lambda **kwargs: lambda: stopped.append("ldap"))
    monkeypatch.setattr(runner, "S3MockServer", FailingS3Mock)
    # The real one changes the global logger of the S3 mock.
    monkeypatch.setattr(runner, "_make_service_logger", lambda name, log_file: logging.getLogger("unused"))

    with pytest.raises(RuntimeError, match="no container"):
        runner.prepare_environment(tmp_path, modes=["dev"], coverage_modes=[], gather_metrics=False,
                                   save_log_on_success=False, toxiproxy_byte_limit=0)
    assert stopped == ["ldap"]

#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""Tests for the version-specific config of the Scylla executable under test."""

import pathlib

import pytest

import test
from test.pylib import scylla_server


@pytest.mark.parametrize("build_ninja, built", [("build.ninja", "build/dev/scylla"),
                                                ("build/build.ninja", "build/Dev/scylla")], ids=["configure.py", "cmake"])
def test_old_release_in_the_source_tree(tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch,
                                        build_ninja: str, built: str) -> None:
    """A release before 2026.4 gets its own experimental features also when it is unpacked in the
    source tree or in the build directory. An executable test.py builds is not asked for its version."""
    monkeypatch.setattr(test, "TOP_SRC_DIR", tmp_path)
    monkeypatch.setattr(test, "BUILD_DIR", tmp_path / "build")

    def config_of(path: str) -> dict:
        exe = tmp_path / path
        exe.parent.mkdir(parents=True)
        exe.write_text("#!/bin/sh\necho 2026.1.16-0.20261110.086ce53c1894\n")
        exe.chmod(0o755)
        return scylla_server.get_current_version_description(str(exe)).config

    old_release = {"experimental_features": list(scylla_server.EXPERIMENTAL_FEATURES_IN_ALL_VERSIONS)}
    assert config_of("release/scylla") == old_release
    assert config_of("build/release-2026.1/scylla") == old_release
    (tmp_path / build_ninja).touch()
    assert config_of(built) == {}

#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""
TLS files a node reads (certificate, key, truststore, CRL), kept in a directory that a
test rewrites while the node runs, and the node's log lines that say what it did.

A node watches these files with inotify and rebuilds its credentials when they change
(seastar/src/net/tls-impl.cc:447-625). How a file is replaced decides which events the
node sees, so a store writes in one of three ways:
  - "in_place": truncate and write the file, as cp does. The watched inode stays; the
    node sees close_write;
  - "rename": write a new file next to it and rename it over the old one, as most
    tools that update a file atomically do. The watched inode is deleted;
  - "kubernetes_secret": the layout of a Kubernetes secret volume. The node's path is
    a symlink <dir>/<name> -> ..data/<name>, ..data is a symlink to a timestamped
    directory, and an update writes a new timestamped directory, renames a new ..data
    symlink over the old one and deletes the old directory. All files of one update
    change at once.

Two traps:
  - "rename" and "in_place" write one file at a time. A pair written key first passes
    a moment where the key and the certificate do not match; a rebuild then fails, and
    seastar logs nothing unless the failure lasts 500 ms (the timer at
    tls-impl.cc:497-505 delays the report; the next attempt waits for the next event);
  - the reload callback logs "Reloaded {files}" or "Exception loading {files}: ..."
    once per credentials object, and one listener may hold more than one on shard 0
    (cql_server builds one per TLS port: transport/generic_server.cc:323-325). One
    line therefore does not mean the whole listener reloaded: check what it presents.
"""
import itertools
import os
import pathlib
import re
import shutil

from test.pylib.log_browsing import ScyllaLogFile

WRITE_STYLES = ("in_place", "rename", "kubernetes_secret")


class TlsFileStore:
    """A directory of TLS files a node reads, rewritten in one of WRITE_STYLES."""

    _DATA = "..data"

    def __init__(self, directory: pathlib.Path, style: str):
        if style not in WRITE_STYLES:
            raise ValueError(f"unknown write style {style!r}")
        self.directory = directory
        self.style = style
        self._versions = itertools.count(1)
        directory.mkdir(parents=True, exist_ok=True)

    def path(self, name: str) -> pathlib.Path:
        """The path the node is configured with."""
        return self.directory / name

    def write(self, files: dict[str, bytes]) -> None:
        """Writes the files, one at a time in the given order (all at once for kubernetes_secret)."""
        if self.style == "kubernetes_secret":
            self._swap(files)
            return
        for name, content in files.items():
            path = self.path(name)
            if self.style == "in_place":
                with open(path, "wb") as f:
                    f.write(content)
            else:
                tmp = path.with_name(f".{name}.new")
                tmp.write_bytes(content)
                os.replace(tmp, path)

    def _swap(self, files: dict[str, bytes]) -> None:
        data = self.directory / self._DATA
        old = data.resolve() if data.is_symlink() else None
        new = self.directory / f"..{next(self._versions):04d}"
        new.mkdir()
        if old is not None:
            for existing in old.iterdir():
                shutil.copyfile(existing, new / existing.name)
        for name, content in files.items():
            (new / name).write_bytes(content)
        tmp_link = self.directory / f"{self._DATA}_tmp"
        tmp_link.symlink_to(new.name)
        os.replace(tmp_link, data)
        for name in files:
            if not self.path(name).is_symlink():
                self.path(name).symlink_to(f"{self._DATA}/{name}")
        if old is not None:
            shutil.rmtree(old)


def reload_line(path: pathlib.Path, outcome: str = "Reloaded|Exception loading") -> str:
    """A regex for the reload callback's log line naming the file at path.

    The files are printed as fmt prints a set of strings: {"/a/b.crt", "/a/b.key"}.
    """
    return rf'({outcome}) \{{[^}}]*"{re.escape(str(path))}"'


async def wait_for_reload(log: ScyllaLogFile, path: pathlib.Path, mark: int, *, timeout: float) -> str:
    """Waits for the first reload line naming path after mark; returns "Reloaded" or "Exception loading"."""
    _, matches = await log.wait_for(reload_line(path), from_mark=mark, timeout=timeout)
    return matches[0][1].group(1)

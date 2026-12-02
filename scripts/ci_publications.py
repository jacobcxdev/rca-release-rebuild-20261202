"""Identify publication paths eligible for CI input checks. A path match alone cannot skip a build."""

import hashlib
import os
import re
import subprocess


ROOT = frozenset({
    "README.md", "LICENSE-APACHE.md", "LICENSE-MIT.md", "AGENTS.md", "CHANGELOG.md",
    "CONTRIBUTING.md", "SECURITY.md", ".github/pull_request_template.md",
    "docs/README.md", "docs/support.md", "docs/roadmap.md", "examples/README.md",
    "fuzz/README.md", "benches/compile/README.md",
})
PUBLICATION = re.compile(
    r"(?:docs/(?:usage|development)|examples/[\w-]+/docs)/[\w-]+\.md"
    r"|examples/[\w-]+/README\.md"
    r"|(?:crates|dependencies)/[\w-]+/(?:README|LICENSE-APACHE|LICENSE-MIT|CHANGELOG|UPSTREAM)\.md"
    r"|plugins/rca/skills/(?:rca|rca-contribute)/(?:SKILL|LICENSE-APACHE|LICENSE-MIT|references/[\w-]+)\.md",
    re.ASCII,
)


def eligible(path):
    """Unknown locations, including nested tests and fixtures, are never assumed to be prose."""
    return path in ROOT or PUBLICATION.fullmatch(path) is not None


def source_identity(revision):
    """Hash the Git tree without the contents of eligible mode-100644 files. Keep their paths and modes."""
    digest = hashlib.sha256()
    tree = subprocess.check_output(["git", "ls-tree", "-rz", "--full-tree", revision])
    for entry in tree.rstrip(b"\0").split(b"\0"):
        header, path = entry.split(b"\t", 1)
        if header.startswith(b"100644 blob ") and eligible(os.fsdecode(path)):
            header = b"100644 publication"
        digest.update(header + b"\t" + path + b"\0")
    return digest.hexdigest()

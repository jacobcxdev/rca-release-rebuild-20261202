"""Public rustdoc output must retain source links without exposing the build host."""

import html
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import tomllib
import unittest
from urllib.parse import quote

from scripts.prepare_public_docs import cargo_commands, package_names

PREPARE = Path(__file__).resolve().parents[1] / "prepare_public_docs.py"


class PublicDocsTests(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name)
        self.docs = self.root / "doc"
        self.source = self.docs / "src" / "sample" / "nested" / "lib.rs.html"
        self.source.parent.mkdir(parents=True)
        # A distinct root makes each escape form a real test, not a match on the temp directory.
        self.cargo = Path(self.root.anchor) / "RCA cache & sources"
        self.description = f'Source of the Rust file `{html.escape(str(self.cargo))}/lib.rs`.'
        self.source.write_text(
            f'<meta name="description" content="{self.description}">'
            '<a href="#1" id="1">1</a><code>pub struct Example;</code>',
            encoding="utf-8",
        )
        for name in ("rca", "rust_composable_architecture", "rca_core", "rca_macros", "rca_test",
                     "rca_tokio", "rca_persistence", "rca_dependencies", "rca_sharing", "rca_sqlite", "async_channel", "event_listener",
                     "event_listener_strategy", "futures_core", "diesel", "diesel_derives", "diesel_migrations"):
            (self.docs / name).mkdir()
            (self.docs / name / "index.html").write_text("example", encoding="utf-8")

    def prepare(self):
        return subprocess.run(
            [sys.executable, str(PREPARE), str(self.docs)], capture_output=True,
            env={**os.environ, "CARGO_HOME": str(self.cargo)}, check=False,
        )

    def test_public_description_names_the_linked_source_not_the_registry(self):
        result = self.prepare()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.source.read_text(), (
            '<meta name="description" content="Source of the Rust file `sample/nested/lib.rs`.">'
            '<a href="#1" id="1">1</a><code>pub struct Example;</code>'
        ))
        self.assertIn("rca/index.html", (self.docs / "index.html").read_text())
        self.assertEqual(self.prepare().returncode, 0)

    def test_rejects_a_build_path_outside_the_source_description(self):
        script = self.docs / "search.js"
        for path in [str(self.cargo / "dep.rs"), html.escape(str(self.cargo / "dep.rs")),
                     quote(str(self.cargo / "dep.rs")), str(self.cargo)]:
            with self.subTest(path=path):
                script.write_text(f'const source = "{path}";', encoding="utf-8")
                result = self.prepare()
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(b"search.js", result.stderr)
                self.assertNotIn(os.fsencode(self.cargo), result.stderr)

    def test_fork_pages_include_their_own_unchanged_licences_and_provenance(self):
        self.assertEqual(self.prepare().returncode, 0)
        root = PREPARE.parents[1]
        for package, library in package_names(root)[0].items():
            fork = root / "dependencies" / package
            if fork.is_dir():
                for notice in ("LICENSE-MIT", "LICENSE-APACHE", "UPSTREAM.md"):
                    with self.subTest(package=package, notice=notice):
                        copy = self.docs / library / notice
                        self.assertTrue(copy.is_file(), copy)
                        self.assertEqual(copy.read_bytes(), (fork / notice).read_bytes())

    def test_sqlite_reference_includes_the_original_grdb_licence(self):
        self.assertEqual(self.prepare().returncode, 0)
        licence = self.docs / "rca_sqlite/LICENSE-GRDB"
        self.assertTrue(licence.is_file())
        self.assertEqual(licence.read_bytes(), (PREPARE.parents[1] / "crates/rca-sqlite/LICENSE-GRDB").read_bytes())

    def test_fork_notice_cannot_be_read_from_another_file_via_a_link(self):
        checkout = self.root / "checkout"
        fork = checkout / "dependencies/rca"
        fork.mkdir(parents=True)
        (checkout / "Cargo.toml").write_text('[workspace]\nmembers=["dependencies/rca"]')
        (checkout / "Cargo.lock").write_text("package=[]")
        (fork / "Cargo.toml").write_text('[package]\nname="rca"')
        for filename in ("LICENSE-APACHE.md", "LICENSE-MIT.md"):
            (checkout / filename).write_text("root licence")
        (fork / "LICENSE-APACHE").symlink_to(checkout / "LICENSE-APACHE.md")
        output = self.root / "site"
        (output / "rca").mkdir(parents=True)
        (output / "rca/index.html").touch()
        (output / "src").mkdir()
        result = subprocess.run([sys.executable, str(PREPARE), str(output), "--source-root", str(checkout)],
                                capture_output=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(b"Unexpected link in fork notice", result.stderr)
        self.assertFalse((output / "rca/LICENSE-APACHE").exists())

    def test_rejects_example_crates_left_by_a_workspace_build(self):
        example = self.docs / "rca_example_search"
        example.mkdir()
        (example / "index.html").touch()
        result = self.prepare()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(b"rca_example_search", result.stderr)

    def test_requires_the_optional_storage_libraries(self):
        for name in ("rca_persistence", "rca_sqlite"):
            with self.subTest(name=name):
                index = self.docs / name / "index.html"
                index.unlink()
                result = self.prepare()
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(f"missing ['{name}']".encode(), result.stderr)
                index.touch()

    def test_inherited_tokio_links_retain_rustdocs_merge_boundaries(self):
        # rustdoc merges these crate fragments by UTF-8 byte length on the next build.
        prefix = "const impls=Object.fromEntries(["
        other = json.dumps(["other", [['§ <a href="AsyncRead::poll_read">poll_read</a>', 0]]], ensure_ascii=False).encode()
        unresolved = (
            '<a href="AsyncRead::poll_read"><code>poll_read</code></a>'
            '<a href="AsyncWrite::poll_write"><code>poll_write</code></a>'
            '<a href="AsyncWrite::poll_write_vectored"><code>poll_write_vectored</code></a>'
            '<code>AsyncRead::poll_read</code>'
        )
        facade = b"," + json.dumps(["rca", [[unresolved, "AsyncWrite", "rca::RuntimeFuture"]]]).encode()
        footer = {"start": len(prefix), "fragment_lengths": [len(other), len(facade)]}
        script = self.docs / "type.impl/core/pin/struct.Pin.js"
        script.parent.mkdir(parents=True)
        script.write_bytes(prefix.encode() + other + facade + b"]);\n//" + json.dumps(footer).encode())

        result = self.prepare()
        self.assertEqual(result.returncode, 0, result.stderr)
        body, manifest = script.read_bytes().rsplit(b"\n//", 1)
        metadata = json.loads(manifest)
        start = metadata["start"]
        first, second = metadata["fragment_lengths"]
        self.assertEqual(body[start:start + first], other)
        fixed = body[start + first:start + first + second]
        self.assertEqual(body[start + first + second:], b"]);")
        contents = json.loads(fixed.removeprefix(b","))[1][0][0]
        locked = tomllib.loads((PREPARE.parents[1] / "Cargo.lock").read_text())["package"]
        version = next(package["version"] for package in locked if package["name"] == "tokio")
        for name, anchor in (("AsyncRead", "tymethod.poll_read"), ("AsyncWrite", "tymethod.poll_write"),
                             ("AsyncWrite", "method.poll_write_vectored")):
            self.assertIn(f'<a href="https://docs.rs/tokio/{version}/tokio/io/trait.{name}.html#{anchor}">', contents)
        self.assertIn("<code>AsyncRead::poll_read</code>", contents)
        before = script.read_bytes()
        self.assertEqual(self.prepare().returncode, 0)
        self.assertEqual(script.read_bytes(), before)

    def test_rejects_unknown_pin_index_without_modifying_it(self):
        script = self.docs / "type.impl/core/pin/struct.Pin.js"
        script.parent.mkdir(parents=True)
        contents = rb'const html = "<a href=\"AsyncRead::poll_read\">";'
        script.write_bytes(contents)
        result = self.prepare()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(b"Unexpected rustdoc Pin implementation index", result.stderr)
        self.assertEqual(script.read_bytes(), contents)

    def test_result_expect_links_use_the_same_rust_docs_as_the_method_source(self):
        version = "1.100.1"
        base = f"https://doc.rust-lang.org/{version}/"
        relative = "../../std/error/index.html"
        direct = f'<a href="{base}std/error/index.html">already linked</a>'
        outside = f'<a href="{relative}">outside the method</a>'
        method = (f'<section id="method.expect" class="method"><a class="src" '
                  f'href="{base}src/core/result.rs.html#1178-1180">Source</a></section>'
                  f'<a href="{relative}#common-message-styles">“Common Message Styles”</a> '
                  f'<a href="{relative}"><code>std::error</code></a> {direct}</details>')
        prefix, suffix = b"const impls=Object.fromEntries([", b"]);\n//"
        fragments = [
            json.dumps(["other", [[outside, 0]]], ensure_ascii=False).encode(),
            b"," + json.dumps(["rca_sqlite", [[method + outside, 0, "rca_sqlite::error::ReadResult"]]],
                             ensure_ascii=False).encode(),
        ]
        footer = {"start": len(prefix), "fragment_lengths": list(map(len, fragments))}
        script = self.docs / "type.impl/core/result/enum.Result.js"
        script.parent.mkdir(parents=True)
        original = prefix + b"".join(fragments) + suffix + json.dumps(footer).encode()
        script.write_bytes(original)

        result = self.prepare()
        self.assertEqual(result.returncode, 0, result.stderr)
        body, metadata = script.read_bytes().rsplit(b"\n//", 1)
        boundaries = json.loads(metadata)
        first, second = boundaries["fragment_lengths"]
        self.assertEqual(boundaries["start"], len(prefix))
        self.assertEqual(body[:len(prefix) + first], prefix + fragments[0])
        # Compare the raw UTF-8 bytes as well as the links the reader sees.
        absolute = (base + "std/error/index.html").encode()
        expected = fragments[1].replace(relative.encode(), absolute, 2)
        self.assertEqual(body[len(prefix) + first:len(prefix) + first + second], expected)
        self.assertEqual(body[len(prefix) + first + second:], b"]);")
        before = script.read_bytes()
        self.assertEqual(self.prepare().returncode, 0)
        self.assertEqual(script.read_bytes(), before)

        # If rustdoc no longer identifies the standard library, do not guess its version.
        missing_source = original.replace(b"src/core/result.rs.html", b"src/core/other1.rs.html")
        script.write_bytes(missing_source)
        result = self.prepare()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(b"Unexpected rustdoc Result implementation index", result.stderr)
        self.assertEqual(script.read_bytes(), missing_source)

    def test_build_plan_uses_only_public_members_and_available_trait_documentation(self):
        workspace = self.root / "minimal"
        (workspace / "rca").mkdir(parents=True)
        (workspace / "internal").mkdir()
        (workspace / "Cargo.toml").write_text('[workspace]\nmembers=["rca","internal"]')
        (workspace / "rca/Cargo.toml").write_text('[package]\nname="rca"')
        (workspace / "internal/Cargo.toml").write_text('[package]\nname="internal"\npublish=false')
        (workspace / "Cargo.lock").write_text('[[package]]\nname="rca"')
        self.assertEqual(cargo_commands(workspace), [
            ["cargo", "doc", "--locked", "--no-deps", "--all-features", "--lib", "-p", "rca"],
        ])
        full, external = package_names(PREPARE.parents[1])
        self.assertEqual(external, ["futures-core"])
        self.assertTrue({"rca-persistence", "rca-sqlite", "rca-dependencies", "rca-sharing"} <= full.keys())
        self.assertFalse(any(name.startswith("rca-example-") for name in full))
        self.assertNotIn("rca-size-probe", full)

    def test_sqlite_forks_get_reference_pages_for_rca_features(self):
        workspace = self.root / "sqlite-workspace"
        workspace.mkdir()
        crates = {"rca": "rca", "rca-diesel": "diesel", "rca-diesel-derives": "diesel_derives",
                  "rca-diesel-migrations": "diesel_migrations"}
        (workspace / "Cargo.toml").write_text("[workspace]\nmembers = " + json.dumps(list(crates)))
        (workspace / "Cargo.lock").write_text('[[package]]\nname = "rca"')
        for name, library in crates.items():
            (workspace / name).mkdir()
            (workspace / name / "Cargo.toml").write_text(f'[package]\nname="{name}"\n[lib]\nname="{library}"')
        commands = cargo_commands(workspace)
        self.assertEqual(package_names(workspace)[0], crates)
        for name in crates.keys() - {"rca"}:
            [command] = [command for command in commands if name in command]
            self.assertNotIn("--all-features", command)
            self.assertIn("--no-default-features", command)
            features = command[command.index("--features") + 1].split(",")
            self.assertIn(f"{name}/sqlite", features)
        self.assertIn("--all-features", next(command for command in commands if "rca" in command))

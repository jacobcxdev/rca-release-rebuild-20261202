"""Capture the native URI tests after the ordinary Windows SQLite suite has passed."""

import gzip
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tomllib


TARGET = "x86_64-pc-windows-msvc"
PACKAGE = Path("crates/rca-sqlite")
CASES = ("connection::tests::windows_disk_paths_support_unicode_and_verbatim_spelling",
         "connection::tests::windows_unc_device_and_unpaired_surrogates_are_not_local_utf8_files")


def library_host(records, root):
    """Resolve the emitted library test executable from Cargo, not a filename glob."""
    matches = [r for r in records if r.get("reason") == "compiler-artifact" and r.get("executable")
               and Path(r["manifest_path"]) == root / PACKAGE / "Cargo.toml"
               and r["target"]["name"] == "rca_sqlite" and r["target"]["kind"] == ["lib"]
               and r["profile"]["test"] and set(r["features"]) == {"default", "derive", "json", "rca"}]
    if len(matches) != 1:
        raise ValueError("Expected one all-features SQLite library test executable")
    record = matches[0]
    path = Path(record["executable"])
    if (not path.is_absolute() or not path.is_file() or path.suffix != ".exe"
            or not path.resolve().is_relative_to(root / "target" / TARGET)
            or path not in map(Path, record["filenames"])):
        raise ValueError("SQLite test executable is outside the selected build")
    return path


def validate_export(blob, source):
    """Reject an empty, unrelated, or wholly unexecuted source export."""
    data = json.loads(blob)
    if data.get("type") == "llvm.coverage.json.export":
        for unit in data["data"]:
            for file in unit["files"]:
                if Path(file["filename"]).resolve() == source and any(s[2] > 0 and s[3] for s in file["segments"]):
                    return
    raise ValueError("Missing native counters for the SQLite connection source")


def instrument_host(root, cargo, env):
    # Only the library test host gets the trailing rustc flags. Keep the native
    # suite's ordinary test profile, target directory and dependency artefacts.
    args = [str(cargo), "rustc", "--locked", "-p", "rca-sqlite", "--all-features", "--lib",
            "--profile", "test", "--target", TARGET, "--message-format=json-render-diagnostics",
            "--", "-C", "instrument-coverage", "-Z", "coverage-options=branch"]
    raw = subprocess.check_output(args, cwd=root, env=env)
    host = library_host([json.loads(line) for line in raw.splitlines() if line.startswith(b"{")], root)
    return host, args


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def new_output(root, destination=None):
    """Start a fresh capture. Never reuse profiles or overwrite a previous attempt."""
    out = Path(destination) if destination is not None else root / "target/windows-sqlite-coverage"
    out.mkdir(parents=True, exist_ok=False)
    return out


def capture(root, toolchain):
    def output(*args):
        return subprocess.check_output(args, cwd=root, text=True).strip()

    cargo, rustc, rustdoc = (Path(output("rustup", "which", "--toolchain", toolchain, name))
                             for name in ("cargo", "rustc", "rustdoc"))
    version = output(rustc, "-vV")
    if f"host: {TARGET}" not in version.splitlines() or f"release: {toolchain}" not in version.splitlines():
        raise ValueError("Windows coverage needs the pinned native compiler")
    llvm = rustc.parent.parent / "lib" / "rustlib" / TARGET / "bin"
    profdata, cov = llvm / "llvm-profdata.exe", llvm / "llvm-cov.exe"
    source = (root / PACKAGE / "src/connection.rs").resolve()
    out = new_output(root, os.environ.get("RCA_WINDOWS_COVERAGE_OUTPUT"))
    receipt = {"commit": output("git", "rev-parse", "HEAD"), "tree": output("git", "rev-parse", "HEAD^{tree}"),
               "rustc": version, "llvm_cov": output(cov, "--version"), "llvm_profdata": output(profdata, "--version"),
               "source_sha256": digest(source), "lock_sha256": digest(root / "Cargo.lock")}
    subprocess.run(["git", "diff", "--exit-code", "HEAD", "--", PACKAGE, "Cargo.lock", "rust-toolchain.toml"],
                   cwd=root, check=True)
    binary, args = instrument_host(root, cargo, dict(os.environ, RUSTC=str(rustc), RUSTDOC=str(rustdoc),
                                                     RUSTC_BOOTSTRAP="1"))
    # Replay the exact emitted binary, with an isolated profile for each path contract.
    binary_sha = digest(binary)
    profiles = []
    for i, case in enumerate(CASES):
        profile = out / f"path-{i}.profraw"
        result = subprocess.run([binary, "--exact", case], cwd=root / PACKAGE,
                                env=dict(os.environ, LLVM_PROFILE_FILE=str(profile)),
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors="replace")
        (out / f"path-{i}.log").write_text(result.stdout, encoding="utf-8")
        print(result.stdout)
        result.check_returncode()
        if (f"test {case} ... ok" not in result.stdout or "1 passed; 0 failed; 0 ignored;" not in result.stdout
                or "LLVM Profile" in result.stdout or not profile.stat().st_size):
            raise ValueError(f"Missing exact native path witness: {case}")
        profiles.append(profile)
    merged = out / "paths.profdata"
    for cmd in ([profdata, "merge", "-sparse", *profiles, "-o", merged],
                [cov, "export", "-format=text", f"-instr-profile={merged}", binary, source]):
        result = subprocess.run(cmd, cwd=root, capture_output=True)
        if result.stderr or result.returncode:
            raise RuntimeError(f"{cmd[0].name} exited {result.returncode}: "
                               f"{result.stderr.decode(errors='replace')}")
    validate_export(result.stdout, source)
    (out / "export.json.gz").write_bytes(gzip.compress(result.stdout, mtime=0))
    if digest(source) != receipt["source_sha256"] or digest(binary) != binary_sha:
        raise ValueError("SQLite source or test executable changed during capture")
    receipt.update(cases=CASES, cargo_args=args, binary_sha256=binary_sha, coverage_complete=False,
                   sha256={p.name: digest(p) for p in sorted(out.iterdir())})
    (out / "receipt.json").write_text(json.dumps(receipt, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    if sys.platform != "win32":
        sys.exit("Run on the native Windows test runner")
    root = Path(__file__).resolve().parents[1]
    capture(root, tomllib.loads((root / "rust-toolchain.toml").read_text())["toolchain"]["channel"])

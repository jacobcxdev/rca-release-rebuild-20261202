"""Check that both products use the same profiling source, manifest and test support."""

import argparse
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
PROFILE = Path("tests/performance-profile")


def sources(root):
    """Include nested workload files and reject paths redirected outside their checkout."""
    profile = root / PROFILE
    source = profile / "src"
    if not source.is_dir():
        raise ValueError(f"missing profiling source: {source}")
    files = {}
    for path in (profile / "Cargo.toml", profile / "tests/support/mod.rs", source, *source.rglob("*")):
        if path.resolve(strict=True) != path:
            raise ValueError(f"redirected profiling input: {path}")
        if not path.is_dir():
            files[path.relative_to(profile)] = path.read_bytes()
    return files


def check(baseline):
    """Verify the comparison checkout without rewriting any profiling input."""
    baseline = baseline.resolve(strict=True)
    manifest = baseline / "crates/rca-core/Cargo.toml"
    if not manifest.is_file() or manifest.resolve() != manifest:
        raise ValueError(f"unsupported performance baseline: expected {manifest}")
    if sources(baseline) != sources(ROOT):
        raise ValueError("profiling workload differs between baseline and candidate")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", type=Path, help="comparison checkout containing the candidate's profiling fixture")
    args = parser.parse_args()
    check(args.baseline)

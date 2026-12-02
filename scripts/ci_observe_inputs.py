"""Record access to tracked Markdown and plugin manifests during a successful Linux command.

With --dep-info-dir, also record matching paths from Cargo's compiler dependency files.
"""

import argparse
import ctypes
import json
import os
from pathlib import Path, PurePosixPath
import re
import struct
import subprocess
import sys
import tempfile

if __package__:
    from . import ci_input_evidence, ci_publications
else:
    import ci_input_evidence
    import ci_publications


# linux/inotify.h. A watch reports access to the file, not which process accessed it.
# A one-shot watch bounds the queue to two events per file, however often it is read.
READ = 0x1 | 0x20  # IN_ACCESS | IN_OPEN
CHANGED = 0x2 | 0x4 | 0x400 | 0x800  # modify, attributes, delete, move
LOST = 0x2000 | 0x4000  # IN_UNMOUNT | IN_Q_OVERFLOW
IGNORED = 0x8000
FLAGS = READ | CHANGED | 0x02000000 | 0x80000000  # don't follow links; one shot
EVENT = struct.Struct("iIII")


def git(*args):
    return subprocess.check_output(["git", *args])


def start_watches(root, paths):
    libc = ctypes.CDLL(None, use_errno=True)
    fd = libc.inotify_init1(os.O_NONBLOCK | os.O_CLOEXEC)
    if fd < 0:
        raise OSError(ctypes.get_errno(), "cannot start filesystem observation")
    watches = {}
    try:
        for path in paths:
            file = root / path
            if file.resolve(strict=True) != file or not file.is_file():
                raise ValueError("watched file is not a regular checkout file")
            wd = libc.inotify_add_watch(fd, os.fsencode(file), ctypes.c_uint32(FLAGS))
            if wd < 0:
                raise OSError(ctypes.get_errno(), "cannot watch a publication file")
            watches.setdefault(wd, set()).add(path)
        return fd, watches
    except BaseException:
        os.close(fd)
        raise


def opened(fd, watches):
    seen = set()
    while True:
        try:
            events = os.read(fd, 65536)
        except BlockingIOError:
            return {path for wd in seen for path in watches[wd]}
        if not events:
            raise ValueError("filesystem observation ended early")
        offset = 0
        while offset < len(events):
            wd, flags, _, name_len = EVENT.unpack_from(events, offset)
            offset += EVENT.size + name_len
            if (offset > len(events) or wd not in watches or flags & (LOST | CHANGED)
                    or flags & IGNORED and wd not in seen):
                raise ValueError("lost a filesystem watch or event")
            if flags & READ:
                seen.add(wd)


def compiler_inputs(root, directory, candidates):
    """Cargo can reuse a compiled target. Read its rustc dependency record as well."""
    def inaccessible(error):
        raise error

    names = {PurePosixPath(name).parts: name for name in candidates}
    found = set()
    count = 0
    records = (Path(folder, name) for folder, _, files in os.walk(directory, onerror=inaccessible)
               for name in files if name.endswith(".d"))
    for record in records:
        if record.is_symlink() or not record.is_file():
            raise ValueError("not a regular dependency record")
        has_rule = False
        for line in record.read_bytes().replace(b"\\\n", b" ").splitlines():
            if line.startswith(b"#"):
                continue  # rustc can also record environment values; do not retain them.
            rule = re.split(rb":(?=\s|$)", line, maxsplit=1)
            if len(rule) != 2:
                continue
            has_rule = True
            if b".md" not in line and b".json" not in line:
                continue
            # rustc emits make prerequisites, and empty rules for individual inputs.
            for word in re.findall(rb"(?:\\.|[^\s\\])+", rule[1] or rule[0]):
                if not word.endswith((b".md", b".json")):
                    continue
                path = os.fsdecode(re.sub(rb"\\(.)", rb"\1", word).replace(b"$$", b"$"))
                path = Path(os.path.normpath(path))
                if path.is_absolute():
                    if path.is_relative_to(root) and (relative := path.relative_to(root).as_posix()) in candidates:
                        found.add(relative)
                else:
                    # Nested Cargo invocations can use another working directory.
                    # If two checkout files fit a relative prerequisite, keep both.
                    suffix = tuple(part for part in path.parts if part != "..")
                    found.update(name for parts, name in names.items() if parts[-len(suffix):] == suffix)
        if not has_rule:
            raise ValueError("could not read Cargo dependency record")
        count += 1
    if not count:
        raise ValueError("Cargo produced no dependency records")
    return found


def observe(output, command, dep_info=None, prior=None):
    if output.exists():
        raise ValueError("observation output already exists")
    root = Path(os.fsdecode(git("rev-parse", "--show-toplevel").rstrip(b"\n")))
    if Path.cwd() != root or sys.platform != "linux":
        raise ValueError("run the observation in the root of a Linux checkout")
    commit = git("rev-parse", "HEAD").decode().strip()
    source = ci_publications.source_identity(commit)
    tracked = git("ls-tree", "-rz", "--name-only", commit).split(b"\0")
    candidates = {path for raw in tracked if ci_input_evidence.valid_path(path := os.fsdecode(raw))}
    earlier = set()
    if prior is not None:
        with prior.open("rb") as stream:
            receipt = ci_input_evidence.parse_receipt(stream.read(ci_input_evidence.LIMIT + 1))
        if (receipt["commit"] != commit or receipt["source"] != source
                or not candidates.issuperset(receipt["paths"])):
            raise ValueError("earlier observation is for a different checkout")
        earlier.update(receipt["paths"])
    fd, watches = start_watches(root, candidates)
    try:
        result = subprocess.run(command)
        if result.returncode:
            return result.returncode if result.returncode > 0 else 128 - result.returncode
        paths = earlier | opened(fd, watches)
    finally:
        os.close(fd)
    if dep_info is not None:
        paths |= compiler_inputs(root, dep_info, candidates)
    if git("rev-parse", "HEAD").decode().strip() != commit:
        raise ValueError("checkout changed during observation")
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("x", encoding="utf-8") as stream:
        json.dump({"schema": 1, "commit": commit, "source": source, "complete": True,
                   "paths": sorted(paths)}, stream, separators=(",", ":"))
        stream.write("\n")
    print(f"Recorded {len(paths)} paths across the input observations.")
    return 0


def quality_step(script):
    """Run one Actions shell step. Only a successful step extends the observation."""
    folder = Path(os.environ["RUNNER_TEMP"]) / "rca-ci-inputs"
    receipt = folder / "steps.json"
    try:
        folder.mkdir()
        prior = None
    except FileExistsError:
        prior = receipt  # Never restart the list if an earlier receipt went missing.
    command = ["bash", "--noprofile", "--norc", "-e", "-o", "pipefail", str(script)]
    with tempfile.TemporaryDirectory(dir=folder) as temporary:
        next_receipt = Path(temporary) / "step.json"
        status = observe(next_receipt, command, prior=prior)
        if status == 0:
            os.replace(next_receipt, receipt)
        return status


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--quality-step", type=Path, metavar="SCRIPT")
    mode.add_argument("--output", type=Path)
    parser.add_argument("--dep-info-dir", type=Path)
    parser.add_argument("--prior", type=Path, help="include observed paths from a receipt for the same commit and source")
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    try:
        if args.quality_step is not None:
            if args.command or args.prior or args.dep_info_dir:
                parser.error("--quality-step takes only the Actions shell script")
            return quality_step(args.quality_step)
        if args.command[:1] != ["--"] or len(args.command) < 2:
            parser.error("expected -- COMMAND [ARG ...]")
        return observe(args.output, args.command[1:], args.dep_info_dir, args.prior)
    except (OSError, ValueError, KeyError, TypeError, subprocess.CalledProcessError) as error:
        print(f"Cannot record test inputs: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())

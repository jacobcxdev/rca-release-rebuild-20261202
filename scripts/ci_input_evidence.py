"""Check the input receipt from the successful CI run selected by the caller.

A run can carry a receipt forward from an earlier observation.
"""

import hashlib
import io
import json
import re
import subprocess
import zipfile
import zlib


ARTIFACT = "markdown-inputs-v1"
LIMIT = 1024 * 1024
MANIFESTS = {".agents/plugins/marketplace.json", "plugins/rca/plugin.json"}


def api(path):
    return subprocess.check_output(["gh", "api", path], timeout=30, stderr=subprocess.DEVNULL)


def download(repo, run_id):
    """Select one immutable artifact by run and ID, never by a branch's latest name."""
    root = f"repos/{repo}/actions"
    items = json.loads(api(f"{root}/runs/{run_id}/artifacts?name={ARTIFACT}&per_page=2"))
    if items["total_count"] != 1 or len(items["artifacts"]) != 1:
        raise ValueError("Expected exactly one input artifact")
    item = items["artifacts"][0]
    if (item["name"] != ARTIFACT or item["expired"] is not False or item["workflow_run"]["id"] != run_id
            or type(item["id"]) is not int or item["id"] <= 0 or not 0 < item["size_in_bytes"] <= LIMIT):
        raise ValueError("Artifact does not identify a usable receipt for this run")
    archive = api(f"{root}/artifacts/{item['id']}/zip")
    if len(archive) != item["size_in_bytes"] or "sha256:" + hashlib.sha256(archive).hexdigest() != item["digest"]:
        raise ValueError("Artifact does not match GitHub's recorded bytes")
    # Read one bounded member in memory. Do not extract paths or links to disk.
    with zipfile.ZipFile(io.BytesIO(archive)) as bundle:
        if bundle.namelist() != ["inputs.json"] or not 0 < bundle.getinfo("inputs.json").file_size <= LIMIT:
            raise ValueError("Unexpected input archive contents")
        return bundle.read("inputs.json")


def object_fields(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("Duplicate receipt field")
    return fields


def valid_path(path):
    return (isinstance(path, str) and (path.endswith(".md") or path in MANIFESTS)
            and path.isprintable() and "\\" not in path and ":" not in path
            and all(part not in {"", ".", ".."} for part in path.split("/")))


def parse_receipt(raw):
    """Check the receipt size, completion flag, identities, and path list."""
    if not isinstance(raw, bytes) or not 0 < len(raw) <= LIMIT:
        raise ValueError("Invalid receipt size")
    try:
        receipt = json.loads(raw, object_pairs_hook=object_fields)
    except RecursionError as error:
        raise ValueError("Receipt is too deeply nested") from error
    if (not isinstance(receipt, dict) or set(receipt) != {"schema", "complete", "source", "commit", "paths"}
            or type(receipt["schema"]) is not int or receipt["schema"] != 1 or receipt["complete"] is not True
            or not isinstance(receipt["commit"], str) or not re.fullmatch("[0-9a-f]{40}", receipt["commit"])
            or not isinstance(receipt["source"], str) or not re.fullmatch("[0-9a-f]{64}", receipt["source"])):
        raise ValueError("Invalid receipt fields")
    paths = receipt["paths"]
    if not isinstance(paths, list) or not all(map(valid_path, paths)) or paths != sorted(set(paths)):
        raise ValueError("Invalid observed paths")
    return receipt


def reuse(repo, run_id, changed, *, matches_source, destination=None):
    """Allow reuse only for a matching source with no changed path in the receipt."""
    try:
        raw = download(repo, run_id)
        receipt = parse_receipt(raw)
        if (set(map(str.casefold, changed)).intersection(map(str.casefold, receipt["paths"]))
                or not matches_source(receipt)):
            return False
        if destination is not None:
            destination.parent.mkdir(parents=True, exist_ok=True)
            with destination.open("xb") as output:
                output.write(raw)
        return True
    except (OSError, ValueError, KeyError, TypeError, RuntimeError, zipfile.BadZipFile,
            EOFError, zlib.error, subprocess.SubprocessError):
        return False

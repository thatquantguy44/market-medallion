"""Check pinned EGM guidance and bounded review evidence, offline and read-only."""

import argparse
import hashlib
import json
import re
import stat
from pathlib import Path, PurePosixPath

if __package__:
    from .verify_agent_skills import snapshot_digest
else:
    from verify_agent_skills import snapshot_digest

REPOSITORY = Path(__file__).resolve().parents[1]
PERSONAS = {"codebase_details", "implementation_readiness"}
BUNDLE = "agents/elephant-goldfish-model"


def keys(value, expected: str) -> None:
    if not isinstance(value, dict) or set(value) != set(expected.split()):
        raise ValueError(f"expected fields: {expected}")


def text(value) -> bool:
    return isinstance(value, str) and bool(value.strip())


def names(value) -> set[str]:
    if (
        not isinstance(value, list)
        or not value
        or not all(text(item) for item in value)
        or len(value) != len(set(value))
    ):
        raise ValueError("expected a nonempty list of distinct names/paths")
    return set(value)


def digest(value) -> bool:
    return isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value) is not None


def safe_file(root: Path, relative: str) -> Path:
    if not text(relative):
        raise ValueError("file path must be nonempty")
    path = PurePosixPath(relative)
    if (
        path.is_absolute()
        or relative != path.as_posix()
        or any(part in {"..", ".git"} for part in path.parts)
        or "\\" in relative
    ):
        raise ValueError(f"unsafe file path: {relative}")
    root = root.resolve()
    file = root / relative
    if any((root / Path(*path.parts[:i])).is_symlink() for i in range(1, len(path.parts) + 1)):
        raise ValueError(f"symlink input is not allowed: {relative}")
    if not file.resolve().is_relative_to(root) or not file.is_file():
        raise ValueError(f"file unavailable: {relative}")
    if not stat.S_ISREG(file.stat().st_mode):
        raise ValueError(f"file must be regular: {relative}")
    return file


def sha(file: Path) -> str:
    return hashlib.sha256(file.read_bytes()).hexdigest()


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate JSON field: {key}")
        result[key] = value
    return result


def load_json(file: Path):
    return json.loads(file.read_text(), object_pairs_hook=unique_object)


def verify_snapshot(root: Path, pin_path: Path) -> dict:
    pin = load_json(pin_path)
    keys(
        pin,
        "schema_version repository revision git_tree license path included_paths "
        "file_count snapshot_sha256 files",
    )
    if (
        type(pin["schema_version"]) is not int
        or pin["schema_version"] != 1
        or pin["repository"] != "https://github.com/google/elephant-goldfish-model.git"
        or pin["license"] != "Apache-2.0"
        or pin["path"] != BUNDLE
        or not all(
            isinstance(pin[k], str) and re.fullmatch(r"[0-9a-f]{40}", pin[k])
            for k in ("revision", "git_tree")
        )
        or type(pin["file_count"]) is not int
        or pin["file_count"] < 1
        or not digest(pin["snapshot_sha256"])
        or not isinstance(pin["files"], dict)
        or not pin["files"]
    ):
        raise ValueError("invalid EGM content pin")
    names(pin["included_paths"])
    if root.is_symlink() or not root.is_dir():
        raise ValueError("EGM snapshot root must be a regular directory")
    # Unlike the shared helper, the EGM bundle permits no symlinks, even internal ones.
    for file in root.rglob("*"):
        if file.is_symlink() or ".git" in file.relative_to(root).parts:
            raise ValueError("EGM snapshot cannot contain symlinks or Git metadata")
        if not file.is_dir() and not stat.S_ISREG(file.stat().st_mode):
            raise ValueError("EGM snapshot entries must be regular files/directories")
    for relative, entry in pin["files"].items():
        file = safe_file(root, relative)
        keys(entry, "sha256 mode")
        if not digest(entry["sha256"]) or entry["mode"] not in {"100644", "100755"}:
            raise ValueError("invalid EGM file pin")
        mode = "100755" if file.stat().st_mode & 0o111 else "100644"
        if sha(file) != entry["sha256"] or mode != entry["mode"]:
            raise ValueError(f"EGM snapshot changed: {relative}")
    actual_digest, count = snapshot_digest(root)
    if (
        actual_digest != pin["snapshot_sha256"]
        or count != pin["file_count"]
        or count != len(pin["files"])
    ):
        raise ValueError("EGM snapshot inventory differs from pin")
    return {"library": "elephant-goldfish-model", "revision": pin["revision"], "files": count}


def verify_review(record: dict, root: Path) -> dict:
    keys(record, "schema_version kind targets context inputs requested_reviewers reviewers")
    if (
        type(record["schema_version"]) is not int
        or record["schema_version"] != 1
        or record["kind"] != "bounded_persona_review"
    ):
        raise ValueError("unsupported EGM review schema")
    targets = names(record["targets"])
    context = names(record["context"])
    if names(record["requested_reviewers"]) != PERSONAS:
        raise ValueError("both bounded-review personas must be requested")
    reviewers = record["reviewers"]
    if not isinstance(reviewers, list) or len(reviewers) != len(PERSONAS):
        raise ValueError("requested reviewers did not all complete")
    required = targets | context
    ids, reports, reviewer_names = set(), set(), set()
    for reviewer in reviewers:
        keys(
            reviewer,
            "name persona standard fresh_context native_agent_id report report_sha256 resolutions",
        )
        name = reviewer["name"]
        if not isinstance(name, str) or name not in PERSONAS or name in reviewer_names:
            raise ValueError("missing/duplicate reviewer identity")
        reviewer_names.add(name)
        if reviewer["persona"] != f"{BUNDLE}/agents/{name}.md":
            raise ValueError("reviewer must use its matching pinned persona")
        identity, report = reviewer["native_agent_id"], reviewer["report"]
        if (
            reviewer["fresh_context"] is not True
            or not text(identity)
            or identity in ids
            or not text(report)
            or report in reports
        ):
            raise ValueError("distinct fresh native reviewers and reports are required")
        ids.add(identity)
        reports.add(report)
        needed = targets | context | {reviewer["persona"], reviewer["standard"]}
        required.update(needed)
        report_file = safe_file(root, report)
        if not digest(reviewer["report_sha256"]) or sha(report_file) != reviewer["report_sha256"]:
            raise ValueError("native return changed")
        native = load_json(report_file)
        keys(native, "status read_paths findings")
        if native["status"] != "completed" or not needed.issubset(names(native["read_paths"])):
            raise ValueError("native reviewer incomplete or missing required reads")
        if not isinstance(native["findings"], list) or not isinstance(
            reviewer["resolutions"], dict
        ):
            raise ValueError("invalid native findings/resolutions")
        finding_ids = set()
        for finding in native["findings"]:
            keys(finding, "id severity scope message")
            if (
                not all(text(finding[k]) for k in finding)
                or finding["id"] in finding_ids
                or finding["severity"] not in {"Blocker", "Major", "Nit"}
            ):
                raise ValueError("invalid or duplicate native finding")
            finding_ids.add(finding["id"])
            resolution = reviewer["resolutions"].get(finding["id"])
            if resolution is None:
                raise ValueError("native finding has no resolution")
            keys(resolution, "disposition rationale authority evidence")
            if not all(text(value) for value in resolution.values()):
                raise ValueError("resolution must record rationale and decision evidence")
            disposition, authority = resolution["disposition"], resolution["authority"]
            if disposition in {"contested", "accepted_risk"}:
                allowed = authority in {"existing_instructions", "user_decision"}
            else:
                allowed = authority == "within_authorized_scope" and (
                    disposition == "fixed"
                    or (disposition == "open" and finding["severity"] == "Nit")
                )
            if not allowed:
                raise ValueError("unresolved finding or unsupported resolution authority")
        if set(reviewer["resolutions"]) != finding_ids:
            raise ValueError("resolution IDs differ from native findings")
    if not isinstance(record["inputs"], dict) or set(record["inputs"]) != required:
        raise ValueError("review input inventory does not match targets/context/personas/standards")
    for relative, expected in record["inputs"].items():
        if not digest(expected) or sha(safe_file(root, relative)) != expected:
            raise ValueError(f"review input changed: {relative}")
    return {"kind": record["kind"], "reviewers": len(reviewers), "inputs": len(required)}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--review", type=Path, help="also validate a bounded native review record")
    args = parser.parse_args(argv)
    try:
        result = verify_snapshot(REPOSITORY / BUNDLE, REPOSITORY / f"{BUNDLE}.lock.json")
        if args.review:
            result["review"] = verify_review(load_json(args.review), REPOSITORY)
        print(json.dumps(result))
        return 0
    except (OSError, ValueError, TypeError) as exc:
        print(f"EGM verification failed: {exc}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

import hashlib
import json
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from scripts.verify_agent_skills import snapshot_digest
from scripts.verify_elephant_goldfish import verify_review, verify_snapshot

ROOT = Path(__file__).resolve().parents[1]


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


@pytest.fixture
def snapshot(tmp_path):
    root = tmp_path / "guidance"
    root.mkdir()
    (root / "LICENSE").write_text("Synthetic fixture license\n")
    digest, count = snapshot_digest(root)
    pin = tmp_path / "pin.json"
    pin.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "repository": "https://github.com/google/elephant-goldfish-model.git",
                "revision": "a" * 40,
                "git_tree": "b" * 40,
                "license": "Apache-2.0",
                "path": "agents/elephant-goldfish-model",
                "included_paths": ["LICENSE"],
                "file_count": count,
                "snapshot_sha256": digest,
                "files": {"LICENSE": {"sha256": sha(root / "LICENSE"), "mode": "100644"}},
            }
        )
    )
    return root, pin


def test_snapshot_is_portable_and_offline(snapshot, monkeypatch, tmp_path):
    root, pin = snapshot
    monkeypatch.setattr(subprocess, "run", lambda *a, **k: pytest.fail("unexpected process"))
    moved = tmp_path / "another checkout"
    shutil.copytree(root, moved)
    assert verify_snapshot(moved, pin)["files"] == 1


@pytest.mark.parametrize(
    "change", ["edit", "missing", "extra", "mode", "escape", "internal_link", "git"]
)
def test_snapshot_rejects_drift(snapshot, tmp_path, change):
    root, pin = snapshot
    if change == "edit":
        (root / "LICENSE").write_text("Altered\n")
    elif change == "missing":
        (root / "LICENSE").unlink()
    elif change == "extra":
        (root / "unreviewed.md").write_text("extra\n")
    elif change == "mode":
        (root / "LICENSE").chmod(0o755)
    elif change == "escape":
        (root / "outside").symlink_to(tmp_path, target_is_directory=True)
    elif change == "internal_link":
        (root / "alias").symlink_to(root / "LICENSE")
    else:
        (root / ".git").mkdir()
    with pytest.raises(ValueError):
        verify_snapshot(root, pin)


@pytest.mark.parametrize(
    "field,value",
    [
        ("schema_version", 2),
        ("revision", "main"),
        ("git_tree", "bad"),
        ("file_count", 0),
        ("files", {"../outside": {"sha256": "a" * 64, "mode": "100644"}}),
    ],
)
def test_snapshot_rejects_invalid_pin(snapshot, field, value):
    root, pin = snapshot
    data = json.loads(pin.read_text())
    data[field] = value
    pin.write_text(json.dumps(data))
    with pytest.raises(ValueError):
        verify_snapshot(root, pin)


@pytest.fixture
def review(tmp_path):
    names = ["codebase_details", "implementation_readiness"]
    record = {
        "schema_version": 1,
        "kind": "bounded_persona_review",
        "targets": ["target.md"],
        "context": ["standard.md"],
        "inputs": {},
        "requested_reviewers": names,
        "reviewers": [],
    }
    for path in ("target.md", "standard.md"):
        (tmp_path / path).write_text("Synthetic review input\n")
    for name in names:
        persona = f"agents/elephant-goldfish-model/agents/{name}.md"
        p = tmp_path / persona
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text("Synthetic reviewer persona\n")
        report = f"{name}-return.json"
        native = {
            "status": "completed",
            "read_paths": ["target.md", "standard.md", persona],
            "findings": [],
        }
        (tmp_path / report).write_text(json.dumps(native))
        record["reviewers"].append(
            {
                "name": name,
                "persona": persona,
                "standard": "standard.md",
                "fresh_context": True,
                "native_agent_id": f"fixture-{name}",
                "report": report,
                "report_sha256": sha(tmp_path / report),
                "resolutions": {},
            }
        )
    paths = set(record["targets"] + record["context"])
    paths.update(r["persona"] for r in record["reviewers"])
    record["inputs"] = {path: sha(tmp_path / path) for path in sorted(paths)}
    return tmp_path, record


def rewrite_return(root, reviewer, transform):
    path = root / reviewer["report"]
    native = json.loads(path.read_text())
    transform(native)
    path.write_text(json.dumps(native))
    reviewer["report_sha256"] = sha(path)


def test_review_accepts_complete_fixture_and_detects_input_drift(review):
    root, record = review
    assert verify_review(record, root)["reviewers"] == 2
    (root / "target.md").write_text("Changed after review\n")
    with pytest.raises(ValueError, match="changed"):
        verify_review(record, root)


@pytest.mark.parametrize(
    "change",
    [
        "failed",
        "missing",
        "history",
        "unread",
        "report",
        "open",
        "escape",
        "duplicate_id",
        "duplicate_report",
        "persona",
    ],
)
def test_incomplete_reviews_cannot_pass(review, change):
    root, record = review
    reviewer = record["reviewers"][0]
    if change == "failed":
        rewrite_return(root, reviewer, lambda n: n.update(status="not_run"))
    elif change == "missing":
        record["reviewers"].pop()
    elif change == "history":
        reviewer["fresh_context"] = False
    elif change == "unread":
        rewrite_return(root, reviewer, lambda n: n["read_paths"].remove("standard.md"))
    elif change == "report":
        (root / reviewer["report"]).write_text("Changed return\n")
    elif change == "open":
        rewrite_return(
            root,
            reviewer,
            lambda n: n["findings"].append(
                {"id": "major", "severity": "Major", "scope": "target.md", "message": "Unresolved"}
            ),
        )
        reviewer["resolutions"]["major"] = {
            "disposition": "open",
            "rationale": "Unresolved",
            "authority": "within_authorized_scope",
            "evidence": "None",
        }
    elif change == "escape":
        record["inputs"]["../outside"] = "a" * 64
    elif change == "duplicate_id":
        record["reviewers"][1]["native_agent_id"] = reviewer["native_agent_id"]
    elif change == "duplicate_report":
        record["reviewers"][1]["report"] = reviewer["report"]
    else:
        reviewer["persona"] = record["reviewers"][1]["persona"]
    with pytest.raises(ValueError):
        verify_review(record, root)


@pytest.mark.parametrize(
    "disposition,authority,passes",
    [
        ("fixed", "within_authorized_scope", True),
        ("accepted_risk", "existing_instructions", True),
        ("contested", "user_decision", True),
        ("accepted_risk", "within_authorized_scope", False),
        ("open", "within_authorized_scope", False),
    ],
)
def test_native_findings_require_exact_resolution_overlay(review, disposition, authority, passes):
    root, record = review
    reviewer = record["reviewers"][0]
    rewrite_return(
        root,
        reviewer,
        lambda n: n["findings"].append(
            {
                "id": "native-major",
                "severity": "Major",
                "scope": "target.md",
                "message": "Native finding",
            }
        ),
    )
    with pytest.raises(ValueError, match="resolution"):
        verify_review(record, root)
    reviewer["resolutions"]["native-major"] = {
        "disposition": disposition,
        "authority": authority,
        "rationale": "Fixture decision",
        "evidence": "Fixture only",
    }
    if passes:
        assert verify_review(record, root)["reviewers"] == 2
    else:
        with pytest.raises(ValueError):
            verify_review(record, root)


def test_actual_snapshot_and_cli_from_another_directory(tmp_path):
    result = verify_snapshot(
        ROOT / "agents/elephant-goldfish-model", ROOT / "agents/elephant-goldfish-model.lock.json"
    )
    assert result["revision"] == "8b1553f5c6dc84c60b7e065f0040199d72c54c54"
    process = subprocess.run(
        [sys.executable, str(ROOT / "scripts/verify_elephant_goldfish.py")],
        cwd=tmp_path,
        capture_output=True,
        text=True,
    )
    assert process.returncode == 0, process.stdout + process.stderr


@pytest.mark.parametrize(
    "change",
    [
        "duplicate_reviewer",
        "unknown_resolution",
        "unread_target",
        "empty_report",
        "empty_authority",
        "duplicate_finding",
        "missing_input",
        "input_symlink",
    ],
)
def test_review_rejects_ambiguous_or_incomplete_evidence(review, change):
    root, record = review
    reviewer = record["reviewers"][0]
    if change == "duplicate_reviewer":
        record["reviewers"][1]["name"] = reviewer["name"]
    elif change == "unknown_resolution":
        reviewer["resolutions"]["not-a-native-finding"] = {}
    elif change == "unread_target":
        rewrite_return(root, reviewer, lambda n: n["read_paths"].remove("target.md"))
    elif change == "empty_report":
        (root / reviewer["report"]).write_text("{}")
        reviewer["report_sha256"] = sha(root / reviewer["report"])
    elif change in {"empty_authority", "duplicate_finding"}:
        finding = {"id": "major", "severity": "Major", "scope": "target.md", "message": "Issue"}
        rewrite_return(
            root,
            reviewer,
            lambda n: n["findings"].extend(
                [finding, finding] if change == "duplicate_finding" else [finding]
            ),
        )
        reviewer["resolutions"]["major"] = {
            "disposition": "accepted_risk",
            "rationale": "Decision",
            "authority": "" if change == "empty_authority" else "user_decision",
            "evidence": "Fixture decision only",
        }
    elif change == "missing_input":
        record["inputs"].pop("target.md")
    else:
        target = root / "target.md"
        target.rename(root / "real-target.md")
        target.symlink_to(root / "real-target.md")
    with pytest.raises(ValueError):
        verify_review(record, root)


def test_open_nit_may_remain_visible(review):
    root, record = review
    reviewer = record["reviewers"][0]
    rewrite_return(
        root,
        reviewer,
        lambda n: n["findings"].append(
            {"id": "nit", "severity": "Nit", "scope": "target.md", "message": "Optional wording"}
        ),
    )
    reviewer["resolutions"]["nit"] = {
        "disposition": "open",
        "rationale": "Nonblocking",
        "authority": "within_authorized_scope",
        "evidence": "Fixture only",
    }
    assert verify_review(record, root)["reviewers"] == 2


def test_cli_rejects_duplicate_json_fields(tmp_path):
    record = tmp_path / "bad-review.json"
    record.write_text('{"schema_version":1,"schema_version":1}')
    process = subprocess.run(
        [
            sys.executable,
            str(ROOT / "scripts/verify_elephant_goldfish.py"),
            "--review",
            str(record),
        ],
        capture_output=True,
        text=True,
    )
    assert process.returncode == 1
    assert "duplicate JSON field" in process.stdout

"""Immutable per-target evidence for one quarantined Inline batch."""

from __future__ import annotations

from pathlib import Path

from datacoolie.orchestration.execution._inline_claims import TOKEN, read_record

BRANCHES = ("quarantine", "main")


def branch_identity(claim: dict, claim_sha256: str, route: dict, branch: str) -> dict:
    rows = route["rejected_rows" if branch == "quarantine" else "accepted_rows"]
    return {
        "invocation_id": claim["invocation_id"], "claim_sha256": claim_sha256,
        "branch": branch, "quality_run_id": route["quality_run_id"], "dataflow_run_id": route["dataflow_run_id"],
        "expected_rows": rows, "target_snapshot": claim["target_snapshots"][branch],
    }


def _optional_record(path: Path) -> dict | None:
    try:
        return read_record(path)
    except FileNotFoundError:
        return None


def branch_evidence(directory: Path, claim: dict, claim_sha256: str) -> dict:
    """Project durable evidence even when the worker never writes its final."""
    route = _optional_record(directory / "routing.json")
    if route is not None:
        candidate, accepted, rejected = (route[key] for key in ("candidate_rows", "accepted_rows", "rejected_rows"))
        if (route["invocation_id"] != claim["invocation_id"] or route["claim_sha256"] != claim_sha256
                or not TOKEN.fullmatch(route["quality_run_id"]) or not route["dataflow_run_id"]
                or any(type(value) is not int or value < 0 for value in (candidate, accepted, rejected))
                or candidate == 0 or candidate != accepted + rejected):
            raise ValueError("Invalid Inline branch routing evidence")

    result = {}
    for branch in BRANCHES:
        snapshot = claim["target_snapshots"][branch]
        summary = {"table_id": snapshot[3], "before_version": snapshot[4],
                   "writer_effect": "NOT_INVOKED", "empty_skip": False, "delta_version": None,
                   "expected_rows": None}
        invoked = _optional_record(directory / f"{branch}-invoked.json")
        ack = _optional_record(directory / f"{branch}-acknowledged.json")
        skipped = _optional_record(directory / f"{branch}-skipped.json")
        if route is None:
            if any(item is not None for item in (invoked, ack, skipped)):
                raise ValueError("Inline branch lacks routing evidence")
        else:
            identity = branch_identity(claim, claim_sha256, route, branch)
            summary["expected_rows"] = identity["expected_rows"]
            if skipped is not None:
                if (skipped != {**identity, "empty_skip": True} or identity["expected_rows"] != 0
                        or invoked is not None or ack is not None):
                    raise ValueError("Invalid Inline empty branch evidence")
                summary["empty_skip"] = True
            if invoked is not None:
                if invoked != {**identity, "writer_effect": "INVOKED_UNKNOWN"} or identity["expected_rows"] <= 0:
                    raise ValueError("Invalid Inline branch invocation")
                summary["writer_effect"] = "INVOKED_UNKNOWN"
            if ack is not None:
                if invoked is None or ack != {**identity, "writer_effect": "ACKNOWLEDGED", "delta_version": snapshot[4] + 1}:
                    raise ValueError("Invalid Inline branch acknowledgement")
                summary.update(writer_effect="ACKNOWLEDGED", delta_version=ack["delta_version"])
        result[branch] = summary

    main, quarantine = result["main"], result["quarantine"]
    if (main["writer_effect"] != "NOT_INVOKED" or main["empty_skip"]) and not (
        quarantine["writer_effect"] == "ACKNOWLEDGED" or quarantine["empty_skip"]
    ):
        raise ValueError("Main Writer preceded the quarantine disposition")
    return result

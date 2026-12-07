"""Durable batch claims for the managed local Inline Writer."""

from __future__ import annotations

import hashlib
from importlib.metadata import version
import json
import os
import re
import sys
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import uuid4

from datacoolie.platforms.local_durable_io import put_immutable, read_bytes, sync_directory
from datacoolie.quality.results._wire import WIRE_CODE, WIRE_DIGEST, wire_id

MAX_RECORD = 64 * 1024
MAX_METADATA = 4 * 1024 * 1024
TOKEN = re.compile(r"[a-f0-9]{32}")
KEY = re.compile(r"[a-f0-9]{64}")
BATCH = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}")
_NATIVE_WRITER_VERSIONS = {"polars": "1.40.1", "deltalake": "1.5.1"}
_OWNER_FILE = ".datacoolie-inline-owner.json"
_PROVISION_INTENT = "provision-intent.json"


def require_native_writer() -> None:
    if any(version(package) != expected for package, expected in _NATIVE_WRITER_VERSIONS.items()):
        raise ValueError("Inline Writer requires the qualified Polars and delta-rs versions")


def digest(contents: bytes) -> str:
    return hashlib.sha256(contents).hexdigest()


def inode(info: os.stat_result) -> list[int]:
    return [info.st_dev, info.st_ino]


def ext4_directory(path: Path) -> int:
    if sys.platform != "linux" or not path.is_absolute() or path.resolve(strict=True) != path or not path.is_dir():
        raise OSError("Inline Writer requires a canonical Linux ext4 directory")
    mounts = []
    for line in Path("/proc/self/mountinfo").read_text().splitlines():
        mount, filesystem = line.split(" - ", 1)
        fields = mount.split()
        root = Path(re.sub(r"\\([0-7]{3})", lambda match: chr(int(match[1], 8)), fields[4]))
        if path.is_relative_to(root):
            mounts.append((len(root.parts), filesystem.split()[0], int(fields[0])))
    deepest = max((depth for depth, _, _ in mounts), default=-1)
    matches = [(kind, mount_id) for depth, kind, mount_id in mounts if depth == deepest]
    if len(matches) != 1 or matches[0][0] != "ext4":
        raise OSError("Inline Writer requires Linux ext4 storage")
    return matches[0][1]


def target_log(target: Path) -> Path:
    log = target / "_delta_log"
    if ext4_directory(target) != ext4_directory(log):
        raise OSError("Inline Writer target and transaction log require the same mount")
    return log


def target_settings(target: Path, table_id: str) -> dict[str, Any]:
    log = target_log(target)
    if any(not os.access(path, os.R_OK | os.W_OK | os.X_OK) for path in (target, log)):
        raise PermissionError("Inline Writer target and transaction log require write access")
    return {"target": str(target), "target_inode": inode(target.stat()),
            "log_inode": inode(log.stat()), "table_id": table_id}


@contextmanager
def target_leases(targets: tuple[Path, ...]):
    from fcntl import LOCK_EX, LOCK_NB, flock

    with ExitStack() as stack:
        descriptors = []
        for target in targets:
            descriptor = os.open(target, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            stack.callback(os.close, descriptor)
            descriptors.append(descriptor)
        for descriptor in sorted(descriptors, key=lambda fd: inode(os.fstat(fd))):
            flock(descriptor, LOCK_EX | LOCK_NB)
        yield tuple(descriptors)


def read_record(path: Path) -> dict[str, Any]:
    value = json.loads(read_bytes(path, MAX_RECORD))
    if not isinstance(value, dict):
        raise ValueError("Invalid Inline Writer record")
    return value


def record(path: Path, value: dict[str, Any]) -> None:
    contents = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    if len(contents) > MAX_RECORD:
        raise ValueError("Inline Writer record exceeds its size limit")
    put_immutable(path, contents)
    if read_bytes(path, MAX_RECORD) != contents:
        raise OSError("Inline Writer record readback differs")


@dataclass(frozen=True)
class Deployment:
    root: Path
    state_id: str
    settings: dict[str, Any]

    @property
    def target(self) -> Path:
        return Path(self.settings["target"])

    @property
    def target_bindings(self) -> dict[str, dict]:
        main = {key: self.settings[key] for key in ("target", "target_inode", "log_inode", "table_id")}
        if self.settings["version"] == 2:
            return {"main": main, "quarantine": self.settings["quarantine"]}
        return {"main": main}

    @property
    def targets(self) -> tuple[Path, ...]:
        return tuple(Path(binding["target"]) for binding in self.target_bindings.values())

    def owner_record(self, binding: dict) -> dict:
        return {"state_id": self.state_id, "root": str(self.root), "root_inode": self.settings["root_inode"], **binding}

    @property
    def batches(self) -> Path:
        return self.root / "batches"

    @classmethod
    def provision(
        cls, root: Path, target: Path, table_id: str, flow: str, workspace: str | None,
        *, fresh_targets: bool, quarantine: dict | None = None, quarantine_default: dict | None = None,
    ) -> str:
        if fresh_targets is not True:
            raise ValueError("Inline provisioning requires confirmed fresh target ownership")
        mount = ext4_directory(root.parent)
        if root.parent / root.name != root or root.name in ("", ".."):
            raise OSError("Inline Writer deployment requires a canonical path")
        if not flow or len(flow) > 256 or (workspace is not None and len(workspace) > 256):
            raise ValueError("Invalid Inline Writer flow or workspace")
        main = target_settings(target, table_id)
        bindings = (main,) if quarantine is None else (main, quarantine)
        targets = tuple(Path(binding["target"]) for binding in bindings)
        with target_leases(targets) as descriptors:
            for path, binding, fd in zip(targets, bindings, descriptors, strict=True):
                if (inode(os.fstat(fd)) != binding["target_inode"]
                        or target_settings(path, binding["table_id"]) != binding):
                    raise OSError("Inline Writer target changed")
            batches = root / "batches"
            intent = root / _PROVISION_INTENT
            final = root / "deployment.json"
            if os.path.lexists(root):
                if ext4_directory(root) != mount or ext4_directory(batches) != mount:
                    raise OSError("Inline Writer provisioning storage changed")
                try:
                    prior = read_record(intent)
                except FileNotFoundError as exc:
                    raise OSError("Existing Inline Writer root has no provisioning intent") from exc
                state_id = prior["state_id"]
                if not isinstance(state_id, str) or not TOKEN.fullmatch(state_id) or any(batches.iterdir()):
                    raise OSError("Inline Writer provisioning intent is no longer eligible")
            else:
                if any(os.path.lexists(path / _OWNER_FILE) for path in targets):
                    raise OSError("Inline Writer target already assigned")
                root.mkdir(mode=0o700)
                batches.mkdir(mode=0o700)
                state_id = uuid4().hex
                prior = None
            settings = {
                "version": 1 if quarantine is None else 2, "state_id": state_id,
                "root_inode": inode(root.stat()), "batches_inode": inode(batches.stat()),
                "owner_markers": True, **main, "flow": flow, "workspace": workspace,
            }
            if quarantine is not None:
                settings.update(quarantine=quarantine, quarantine_default=quarantine_default)
            deployment = cls(root, state_id, settings)
            if prior is not None and prior != settings:
                raise OSError("Inline Writer provisioning intent changed")
            if os.path.lexists(final) and cls.open(root, state_id).settings != settings:
                raise OSError("Inline Writer deployment changed")
            markers = [(path / _OWNER_FILE, deployment.owner_record(binding))
                       for path, binding in zip(targets, bindings, strict=True)]
            if any(os.path.lexists(path) and read_record(path) != value for path, value in markers):
                raise OSError("Inline Writer target already assigned")
            sync_directory(root.parent)
            sync_directory(root)
            record(intent, settings)
            for path, value in markers:
                record(path, value)
            record(final, settings)
            return state_id

    @classmethod
    def open(cls, root: Path, state_id: str) -> Deployment:
        mount = ext4_directory(root)
        settings = read_record(root / "deployment.json")
        deployment = cls(root, state_id, settings)
        if (not TOKEN.fullmatch(state_id) or settings["version"] not in (1, 2) or settings["state_id"] != state_id
                or settings["root_inode"] != inode(root.stat())
                or ext4_directory(deployment.batches) != mount
                or settings["batches_inode"] != inode(deployment.batches.stat())):
            raise OSError("Inline Writer deployment state changed")
        for binding in deployment.target_bindings.values():
            target = Path(binding["target"])
            if (binding["target_inode"] != inode(target.stat())
                    or binding["log_inode"] != inode(target_log(target).stat())):
                raise OSError("Inline Writer target identity changed")
            marker = target / _OWNER_FILE
            if (settings.get("owner_markers") is True or settings["version"] == 2 or os.path.lexists(marker)):
                if read_record(marker) != deployment.owner_record(binding):
                    raise OSError("Inline Writer target ownership changed")
        return deployment

    def check_lease(self, descriptors: tuple[int, ...]) -> None:
        from fcntl import LOCK_EX, LOCK_NB, flock

        if Deployment.open(self.root, self.state_id).settings != self.settings:
            raise OSError("Inline Writer deployment changed")
        if self.settings.get("owner_markers") is not True:
            raise OSError("Legacy Inline Writer ledger requires verified ownership before new writes")
        for descriptor, binding in zip(descriptors, self.target_bindings.values(), strict=True):
            if inode(os.fstat(descriptor)) != binding["target_inode"]:
                raise OSError("Inline Writer target lease changed")
            flock(descriptor, LOCK_EX | LOCK_NB)

    def reserve(self, key: str, claim: dict[str, Any]) -> Path:
        directory = self.batches / key
        directory.mkdir(mode=0o700)
        # A crash after mkdir leaves a reserved but unresolved batch.
        sync_directory(self.batches)
        record(directory / "claim.json", claim)
        return directory


def _validate_delivery(final: dict[str, Any]) -> None:
    delivery = final["delivery"]
    state = delivery["state"]
    if state not in ("OFF", "NO_RESULT", "FAILED", "PREPARED"):
        raise ValueError("Invalid Inline delivery state")
    if state == "FAILED" and not WIRE_CODE.fullmatch(delivery["error_code"]):
        raise ValueError("Invalid Inline delivery failure")
    if state == "PREPARED" and (delivery["part_id"] != final["invocation_id"]
            or not WIRE_DIGEST.fullmatch(delivery["envelope_sha256"])
            or delivery["publication_id"] != wire_id("publication", final["quality_run_id"], "terminal")
            or not isinstance(delivery["roots"], dict)):
        raise ValueError("Invalid Inline delivery reference")


def _validate_routed_final(final: dict[str, Any]) -> None:
    if final["selected_action"] != "reject_rows":
        raise ValueError("Unknown Inline routing action")
    _validate_delivery(final)
    state = final["delivery"]["state"]
    counts = final["row_counts"]
    if final["quality_run_id"] is None:
        if counts is not None or state not in ("OFF", "NO_RESULT") or final["writer_effect"] != "NOT_INVOKED":
            raise ValueError("Invalid early Inline routing outcome")
        return
    if state == "NO_RESULT":
        raise ValueError("Missing Inline delivery decision")
    candidate, accepted, rejected, discarded = (counts[key] for key in (
        "candidate_rows", "accepted_rows", "rejected_rows", "discarded_rows",
    ))
    if any(value is not None and (type(value) is not int or value < 0)
           for value in (candidate, accepted, rejected, discarded)):
        raise ValueError("Invalid Inline routing counts")
    if accepted is None or rejected is None:
        if accepted is not None or rejected is not None:
            raise ValueError("Incomplete Inline routing split")
    elif candidate != accepted + rejected:
        raise ValueError("Inline split does not conserve candidate rows")
    if final["writer_effect"] == "ACKNOWLEDGED":
        if not accepted or discarded != rejected:
            raise ValueError("Invalid acknowledged Inline split")
    elif final["status"] == "skipped":
        if (accepted != 0 or not rejected or discarded != rejected or final["reason"] != "INLINE_ALL_REJECTED"
                or final["action_outcome"] != "ALLOWED"):
            raise ValueError("Invalid Inline no-op")
    elif discarded not in (0, None) or final["action_outcome"] != "BLOCKED":
        raise ValueError("Invalid blocked Inline split")


def _validate_observe_block_final(directory: Path, final: dict[str, Any]) -> None:
    action = final["selected_action"]
    if action not in ("observe", "block"):
        raise ValueError("Unknown Inline publication action")
    inputs = read_record(directory / "input.json")
    if (inputs["invocation_id"] != final["invocation_id"] or inputs["claim_sha256"] != final["claim_sha256"]
            or inputs["selected_action"] != action or inputs["publication_mode"] != "best_effort"):
        raise ValueError("Inline publication action differs from prepared input")
    _validate_delivery(final)
    delivery = final["delivery"]["state"]
    if final["quality_run_id"] is None:
        if delivery != "NO_RESULT" or final["writer_effect"] != "NOT_INVOKED":
            raise ValueError("Invalid early Inline publication outcome")
    elif delivery not in ("PREPARED", "FAILED"):
        raise ValueError("Missing Inline publication decision")
    elif final["writer_effect"] == "ACKNOWLEDGED":
        admitted = ("PASS", "FAIL") if action == "observe" else ("PASS",)
        if final["verdict"] not in admitted:
            raise ValueError("Acknowledged Inline Writer violates the policy action")
    elif final["status"] != "failed" or final["action_outcome"] != "BLOCKED":
        raise ValueError("Invalid Inline no-write publication outcome")


def _validate_pair_final(directory: Path, claim: dict, final: dict) -> None:
    from datacoolie.orchestration.execution._inline_branches import branch_evidence

    if final["selected_action"] != "quarantine":
        raise ValueError("Unknown paired Inline routing action")
    _validate_delivery(final)
    branches = branch_evidence(directory, claim, final["claim_sha256"])
    if final["branches"] != branches or final["delta_version"] != branches["main"]["delta_version"]:
        raise ValueError("Inline pair outcome differs from durable branch evidence")
    effects = {branch["writer_effect"] for branch in branches.values()}
    if "INVOKED_UNKNOWN" in effects:
        raise ValueError("Inline pair requires reconciliation")
    counts = final["row_counts"]
    if final["quality_run_id"] is None:
        if (counts is not None or final["delivery"]["state"] not in ("OFF", "NO_RESULT")
                or any(branch["expected_rows"] is not None for branch in branches.values())):
            raise ValueError("Invalid early Inline pair outcome")
    else:
        if final["delivery"]["state"] == "NO_RESULT":
            raise ValueError("Missing Inline pair reporting decision")
        accepted, rejected = counts["accepted_rows"], counts["rejected_rows"]
        if ((accepted is None) != (rejected is None) or counts["discarded_rows"] not in (0, None)
                or any(value is not None and (type(value) is not int or value < 0)
                       for value in (counts["candidate_rows"], accepted, rejected))
                or (accepted is not None and counts["candidate_rows"] != accepted + rejected)):
            raise ValueError("Invalid Inline pair counts")
        if any(branch["expected_rows"] is not None for branch in branches.values()):
            route = read_record(directory / "routing.json")
            if (route["quality_run_id"] != final["quality_run_id"] or route["dataflow_run_id"] != final["dataflow_run_id"]
                    or route["candidate_rows"] != counts["candidate_rows"]
                    or accepted != branches["main"]["expected_rows"] or rejected != branches["quarantine"]["expected_rows"]):
                raise ValueError("Inline pair final differs from the routed candidate")
    if "ACKNOWLEDGED" in effects:
        inputs = read_record(directory / "input.json")
        if (inputs["invocation_id"] != claim["invocation_id"] or inputs["claim_sha256"] != final["claim_sha256"]
                or final["writer_effect"] != "ACKNOWLEDGED" or final["status"] != "succeeded"
                or final["action_outcome"] != "ALLOWED"
                or not all(branch["writer_effect"] == "ACKNOWLEDGED" or branch["empty_skip"]
                           for branch in branches.values())):
            raise ValueError("Inline pair requires reconciliation")
    elif (final["writer_effect"] != "NOT_INVOKED" or final["status"] not in ("failed", "skipped")
          or (final["quality_run_id"] is not None and final["action_outcome"] != "BLOCKED")):
        raise ValueError("Invalid Inline pair veto")


def completed(directory: Path, state_id: str) -> dict[str, Any]:
    """Validate a final record against its claim and independent Writer evidence."""
    claim = read_record(directory / "claim.json")
    final = read_record(directory / "final.json")
    started = read_record(directory / "started.json")
    if ((claim["version"], final["version"]) not in ((1, 1), (1, 2), (2, 3), (1, 4))
            or claim["state_id"] != state_id or claim["batch_key"] != directory.name
            or not TOKEN.fullmatch(claim["invocation_id"])
            or not TOKEN.fullmatch(started["worker_id"]) or started["invocation_id"] != claim["invocation_id"]
            or final["invocation_id"] != claim["invocation_id"]
            or final["automatic_business_retry_allowed"] is not False
            or final["claim_sha256"] != digest(read_bytes(directory / "claim.json", MAX_RECORD))):
        raise ValueError("Uncorrelated Inline Writer final record")
    if final["version"] == 2:
        _validate_routed_final(final)
    elif final["version"] == 4:
        _validate_observe_block_final(directory, final)
    if final["quality_run_id"] is not None:
        if (not TOKEN.fullmatch(final["quality_run_id"]) or not KEY.fullmatch(final["decision_sha256"])
                or not KEY.fullmatch(final["terminal_sha256"])
                or (final["version"] == 1 and final["receipt_status"] != "NOT_REQUESTED")):
            raise ValueError("Invalid Inline Quality terminal evidence")
    if final["version"] == 3:
        _validate_pair_final(directory, claim, final)
        return final
    if final["writer_effect"] == "ACKNOWLEDGED":
        inputs = read_record(directory / "input.json")
        invoked = read_record(directory / "invoked.json")
        ack = read_record(directory / "acknowledged.json")
        if (inputs["invocation_id"] != claim["invocation_id"] or inputs["claim_sha256"] != final["claim_sha256"]
                or invoked["invocation_id"] != claim["invocation_id"]
                or invoked["claim_sha256"] != final["claim_sha256"] or invoked["writer_effect"] != "INVOKED_UNKNOWN"
                or invoked["quality_run_id"] != final["quality_run_id"]
                or invoked["dataflow_run_id"] != final["dataflow_run_id"]
                or ack != {**invoked, "writer_effect": "ACKNOWLEDGED", "delta_version": claim["target_version"] + 1}
                or final["delta_version"] != ack["delta_version"]
                or final["status"] != "succeeded" or final["action_outcome"] != "ALLOWED"):
            raise ValueError("Invalid Inline Writer acknowledgement")
    elif (final["writer_effect"] != "NOT_INVOKED" or final["status"] not in ("failed", "skipped")
          or final["delta_version"] is not None
          or os.path.lexists(directory / "invoked.json") or os.path.lexists(directory / "acknowledged.json")):
        raise ValueError("Inline Writer effect needs reconciliation")
    return final

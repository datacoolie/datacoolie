"""Canonical layout and membership checks for JSONL Quality Result parts."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date
from typing import Callable
from uuid import UUID

from datacoolie.core.exceptions import ConfigurationError
from datacoolie.quality.results._build import ResultBundle, _publication_records
from datacoolie.quality.results._wire import SCHEMA_VERSION, WIRE_DIGEST, canonical_json, digest, require


DATASETS = ("runs", "groups", "checks")
RECORD_TYPES = ("quality_run_result", "quality_group_result", "quality_check_result")
MAX_PART_BYTES = 16 * 1024**2
MAX_PART_BUNDLES = 256
MAX_MANIFEST_BYTES = 2 * 1024**2


def manifest_path(part_id: str) -> str:
    require(isinstance(part_id, str) and len(part_id) == 32, "PART_ID")
    try:
        valid = UUID(hex=part_id, version=None).hex == part_id
    except ValueError:
        valid = False
    require(valid, "PART_ID")
    return f"manifests/{part_id}.json"


def dataset_path(part_id: str, dataset: str, partition: str | None, payload_digest: str) -> str:
    require(isinstance(payload_digest, str) and WIRE_DIGEST.fullmatch(payload_digest), "PART_DATASET_DIGEST")
    filename = f"{part_id}-{payload_digest.removeprefix('sha256:')}.jsonl"
    if partition is not None:
        require(isinstance(partition, str) and len(partition) == 10, "PART_DATE")
        try:
            valid = date.fromisoformat(partition).isoformat() == partition
        except ValueError:
            valid = False
        require(valid, "PART_DATE")
        return f"{dataset}/__run_date={partition}/{filename}"
    return f"{dataset}/{filename}"


@dataclass(frozen=True, slots=True)
class ResultPart:
    """A complete part and the exact M4a publications it contains."""

    part_id: str
    partition_date: str | None
    manifest: bytes
    payloads: tuple[bytes, ...]
    bundles: tuple[ResultBundle, ...]

    def files(self) -> tuple[tuple[str, bytes], ...]:
        return tuple(
            (dataset_path(self.part_id, dataset, self.partition_date, digest(payload)), payload)
            for dataset, payload in zip(DATASETS, self.payloads, strict=True)
            if payload
        )


def bundle_rows(bundle: ResultBundle) -> tuple[tuple[str, str], tuple[tuple[bytes, ...], ...]]:
    records = _publication_records(bundle)
    run = records[0]
    require(bundle.stage == "terminal" and run["quality_result_schema_version"] == SCHEMA_VERSION,
            "PART_REQUIRES_TERMINAL_1_1")
    if run["mode"] == "inline":
        execution = ("job", run["job_id"]) if run.get("job_id") else ("flow", run["dataflow_run_id"])
    else:
        execution = ("assessment", run["assessment_run_id"])
    rows: list[list[bytes]] = [[], [], []]
    for raw, record in zip(bundle.payload[:-1].split(b"\n"), records, strict=True):
        require(raw == canonical_json(record), "NON_CANONICAL_BUNDLE")
        rows[RECORD_TYPES.index(record["_type"])].append(raw + b"\n")
    require(b"".join(line for group in rows for line in group) == bundle.payload, "PART_RECORD_ORDER")
    return execution, tuple(tuple(group) for group in rows)


def freeze_part(part_id: str, partition: str | None, bundles: tuple[ResultBundle, ...]) -> ResultPart:
    manifest_path(part_id)
    require(0 < len(bundles) <= MAX_PART_BUNDLES, "PART_BUNDLE_COUNT")
    require(len({bundle.publication_id for bundle in bundles}) == len(bundles), "PART_DUPLICATE_PUBLICATION")
    require(sum(len(bundle.payload) for bundle in bundles) <= MAX_PART_BYTES, "PART_SIZE")
    rows = [bytearray(), bytearray(), bytearray()]
    counts = [0, 0, 0]
    publications = []
    execution = None
    for bundle in bundles:
        owner, bundle_datasets = bundle_rows(bundle)
        require(execution is None or owner == execution, "PART_EXECUTION_MISMATCH")
        execution = owner
        ranges = {}
        for index, group in enumerate(bundle_datasets):
            start = len(rows[index])
            rows[index].extend(b"".join(group))
            counts[index] += len(group)
            ranges[DATASETS[index]] = {"offset": start, "size": len(rows[index]) - start, "count": len(group)}
        publications.append({
            "id": bundle.publication_id, "digest": bundle.payload_digest,
            "count": bundle.record_count, "ranges": ranges,
        })
    payloads = tuple(bytes(row) for row in rows)
    files = {}
    for name, payload, count in zip(DATASETS, payloads, counts, strict=True):
        checksum = digest(payload)
        path = dataset_path(part_id, name, partition, checksum)
        files[name] = {
            "path": path if payload else None, "size": len(payload), "count": count,
            "digest": checksum if payload else None,
        }
    manifest = canonical_json({
        "version": "1.0", "part_id": part_id, "partition_date": partition,
        "files": files, "publications": publications,
    })
    require(len(manifest) <= MAX_MANIFEST_BYTES, "PART_MANIFEST_SIZE")
    return ResultPart(part_id, partition, manifest, payloads, bundles)


def read_part(
    part_id: str, manifest: bytes, read_payload: Callable[[str, int], bytes],
) -> ResultPart:
    """Verify a manifest and all row slices before releasing any publication."""
    manifest_path(part_id)
    require(0 < len(manifest) <= MAX_MANIFEST_BYTES, "PART_MANIFEST_SIZE")
    try:
        document = json.loads(manifest)
        require(document["part_id"] == part_id and document["version"] == "1.0", "PART_MANIFEST_IDENTITY")
        partition = document["partition_date"]
        payloads = []
        total = 0
        for name in DATASETS:
            entry = document["files"][name]
            size = entry["size"]
            require(type(size) is int and 0 <= size <= MAX_PART_BYTES - total, "PART_SIZE")
            total += size
            path = dataset_path(part_id, name, partition, entry["digest"]) if size else None
            require(entry["path"] == path, "PART_DATASET_PATH")
            payload = read_payload(path, size) if path is not None else b""
            require(len(payload) == size, "PART_DATASET_SIZE")
            require(entry["digest"] == (digest(payload) if size else None), "PART_DATASET_DIGEST")
            payloads.append(payload)
        members = document["publications"]
        require(isinstance(members, list) and 0 < len(members) <= MAX_PART_BUNDLES, "PART_BUNDLE_COUNT")
        bundles = []
        offsets = [0, 0, 0]
        for member in members:
            sections = []
            for index, name in enumerate(DATASETS):
                section = member["ranges"][name]
                offset, size = section["offset"], section["size"]
                require(type(offset) is int and type(size) is int and offset == offsets[index]
                        and 0 <= size <= len(payloads[index]) - offset, "PART_MEMBER_RANGE")
                offsets[index] += size
                sections.append(payloads[index][offset:offset + size])
            payload = b"".join(sections)
            require(member["digest"] == digest(payload), "PART_PUBLICATION_DIGEST")
            require(type(member["count"]) is int and isinstance(member["id"], str), "PART_MEMBER_SHAPE")
            bundles.append(ResultBundle(member["id"], "terminal", payload, member["count"]))
        require(offsets == [len(payload) for payload in payloads], "PART_UNCLAIMED_ROWS")
    except (KeyError, TypeError, ValueError, RecursionError):
        raise ConfigurationError(
            "Invalid Quality Result part manifest", details={"reason_code": "PART_MANIFEST_SHAPE"},
        ) from None
    result = freeze_part(part_id, partition, tuple(bundles))
    require(manifest == result.manifest, "PART_MANIFEST_MISMATCH")
    return result

"""Direct local JSONL sink for Quality Results."""

from __future__ import annotations

import json
import re
import sys
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, Literal
from uuid import uuid4

from datacoolie.core.constants import ConnectionType, Format
from datacoolie.core.exceptions import ConfigurationError
from datacoolie.core.models.connection import Connection
from datacoolie.quality.results._build import ResultBundle
from datacoolie.platforms.local_durable_io import PartConflict, put_immutable, read_bytes, sync_entry_tree
from datacoolie.quality.results._jsonl_part import (
    MAX_MANIFEST_BYTES,
    MAX_PART_BYTES,
    ResultPart,
    freeze_part,
    manifest_path,
    read_part,
)
from datacoolie.quality.results._receipt import ConfirmationEvidence, build_receipt
from datacoolie.quality.results._records import ReceiptRecord
from datacoolie.quality.results._validate import validate_bundle
from datacoolie.quality.results._wire import canonical_json, digest, require, utc


_STATE_HEADER_BYTES = 32 * 1024
_STATE_BYTES = _STATE_HEADER_BYTES + MAX_MANIFEST_BYTES + MAX_PART_BYTES
_STATE_NAME = re.compile(r"([0-9a-f]{32})\.part")


@dataclass(frozen=True, slots=True)
class PartDelivery:
    part_id: str | None
    receipts: tuple[ReceiptRecord, ...]


@dataclass(frozen=True, slots=True)
class ManagedResultRef:
    part_id: str
    envelope_digest: str
    publication_id: str
    payload_digest: str


@dataclass(frozen=True, slots=True)
class VerifiedManagedResult:
    """Authorization projection resolved from a verified business final."""

    reference: ManagedResultRef
    expected_run: dict[str, str] | None = None


def _root(path: Path) -> Path:
    require(path.is_absolute(), "PART_ROOT_NOT_ABSOLUTE")
    return path.resolve()


def _isolated(root: Path, recovery: Path) -> None:
    require(not root.is_relative_to(recovery) and not recovery.is_relative_to(root), "PART_ROOT_OVERLAP")


def _native_linux() -> None:
    require(sys.platform == "linux", "PART_BACKEND_UNSUPPORTED")


def _failed(part: ResultPart, status: Literal["FAILED", "UNKNOWN"], code: str) -> PartDelivery:
    receipts = tuple(build_receipt("best_effort", bundle=bundle, status=status, error_code=code)
                     for bundle in part.bundles)
    return PartDelivery(part.part_id, receipts)


def _encode_state(root: Path, part: ResultPart) -> bytes:
    header = canonical_json({"root": str(root), "manifest_size": len(part.manifest)}) + b"\n"
    require(len(header) <= _STATE_HEADER_BYTES, "PART_STATE_HEADER")
    return b"".join((header, part.manifest, *part.payloads))


def _decode_state(part_id: str, state: bytes, recovery_root: Path) -> tuple[Path, ResultPart]:
    header, newline, data = state.partition(b"\n")
    require(newline and len(header) < _STATE_HEADER_BYTES, "PART_STATE_HEADER")
    try:
        metadata = json.loads(header)
        path, size = metadata["root"], metadata["manifest_size"]
    except (KeyError, TypeError, ValueError, RecursionError):
        raise ConfigurationError("Invalid Quality Result recovery header") from None
    require(isinstance(path, str) and type(size) is int and 0 < size <= min(MAX_MANIFEST_BYTES, len(data)),
            "PART_STATE_HEADER")
    root = Path(path)
    require(root == _root(root), "PART_ROOT_CHANGED")
    _isolated(root, recovery_root)
    manifest, payload = data[:size], data[size:]
    pos = 0

    def read_payload(_path: str, size: int) -> bytes:
        nonlocal pos
        content = payload[pos:pos + size]
        pos += size
        return content

    part = read_part(part_id, manifest, read_payload)
    require(len(payload) == pos and state == _encode_state(root, part), "PART_STATE_MISMATCH")
    return root, part


class JsonlResultSink:
    """Publish parts to a dedicated local File/JSONL connection."""

    def __init__(
        self,
        connection: Connection,
        recovery_root: Path,
        *,
        clock: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
    ) -> None:
        require(connection.connection_type == ConnectionType.FILE.value and connection.format == Format.JSONL.value,
                "PART_CONNECTION_TYPE")
        require(connection.base_path, "PART_ROOT_REQUIRED")
        self.root = _root(Path(connection.base_path))
        self.recovery_root = _root(recovery_root)
        _isolated(self.root, self.recovery_root)
        self.partition_by_date = connection.configure.get("partition_by_date", True)
        require(type(self.partition_by_date) is bool, "PART_PARTITION_FLAG")
        self._clock = clock

    def publish(
        self, bundles: tuple[ResultBundle, ...], started_at: datetime, *, part_id: str | None = None,
    ) -> PartDelivery:
        """Freeze a part in recovery storage before touching the result root."""
        part = self._part(bundles, started_at, uuid4().hex if part_id is None else part_id)
        failure = self._store(part, self.recovery_root / f"{part.part_id}.part", _encode_state(self.root, part))
        return failure if failure is not None else self._publish(self.root, part)

    def _part(self, bundles: tuple[ResultBundle, ...], started_at: datetime, part_id: str) -> ResultPart:
        _native_linux()
        day = utc(started_at)[:10]
        return freeze_part(part_id, day if self.partition_by_date else None, bundles)

    def _store(self, part: ResultPart, state_path: Path, envelope: bytes) -> PartDelivery | None:
        try:
            put_immutable(state_path, envelope)
            sync_entry_tree(state_path, self.recovery_root)
        except PartConflict:
            return _failed(part, "FAILED", "PART_STATE_CONFLICT")
        except OSError:
            return _failed(part, "FAILED", "PART_STATE_WRITE")
        return None

    def prepare_managed(
        self, bundle: ResultBundle, started_at: datetime, part_id: str,
    ) -> ManagedResultRef | PartDelivery:
        """Stage bytes for an Inline business final, invisible to ordinary retry."""
        part = self._part((bundle,), started_at, part_id)
        envelope = _encode_state(self.root, part)
        failure = self._store(part, self.recovery_root / f"{part_id}.managed", envelope)
        return failure if failure is not None else ManagedResultRef(
            part_id, digest(envelope), bundle.publication_id, bundle.payload_digest,
        )

    def deliver_managed(
        self, *, resolve_verified_final: Callable[[], VerifiedManagedResult],
    ) -> PartDelivery:
        """Verify the finalized Inline reference before any result-root write."""
        _native_linux()
        authorization = resolve_verified_final()
        require(isinstance(authorization, VerifiedManagedResult), "PART_FINAL_REQUIRED")
        reference = authorization.reference
        part_id = reference.part_id
        manifest_path(part_id)
        state_path = self.recovery_root / f"{part_id}.managed"
        envelope = read_bytes(state_path, _STATE_BYTES)
        require(digest(envelope) == reference.envelope_digest, "PART_STATE_MISMATCH")
        root, part = _decode_state(part_id, envelope, self.recovery_root)
        require(root == self.root and tuple(
            (bundle.publication_id, bundle.payload_digest) for bundle in part.bundles
        ) == ((reference.publication_id, reference.payload_digest),), "PART_STATE_MISMATCH")
        if authorization.expected_run is not None:
            run, *_ = validate_bundle(part.bundles[0].payload)
            require(all(run.get(key) == value for key, value in authorization.expected_run.items()), "PART_RUN_MISMATCH")
        try:
            sync_entry_tree(state_path, self.recovery_root)
        except OSError:
            return _failed(part, "UNKNOWN", "PART_STATE_SYNC")
        return self._publish(root, part)

    def recovery_part_ids(self) -> tuple[str, ...]:
        """Find retained recovery envelopes, including already confirmed parts."""
        _native_linux()
        require(self.recovery_root.resolve() == self.recovery_root, "PART_ROOT_CHANGED")
        try:
            return tuple(sorted(match[1] for path in self.recovery_root.iterdir()
                                if (match := _STATE_NAME.fullmatch(path.name))))
        except FileNotFoundError:
            return ()

    def retry(self, part_id: str) -> PartDelivery:
        """Deliver an existing recovery envelope using its original root and partition."""
        _native_linux()
        manifest_path(part_id)
        state_path = self.recovery_root / f"{part_id}.part"
        root, part = _decode_state(part_id, read_bytes(state_path, _STATE_BYTES), self.recovery_root)
        try:
            sync_entry_tree(state_path, self.recovery_root)
        except OSError:
            return _failed(part, "UNKNOWN", "PART_STATE_SYNC")
        return self._publish(root, part)

    def read(self, part_id: str) -> ResultPart:
        """Read only a manifest-backed complete part from this result root."""
        _native_linux()
        manifest = read_bytes(self.root / manifest_path(part_id), MAX_MANIFEST_BYTES)
        return read_part(part_id, manifest, lambda path, size: read_bytes(self.root / path, size))

    def _publish(self, root: Path, part: ResultPart) -> PartDelivery:
        path = root / manifest_path(part.part_id)
        try:
            existing = read_bytes(path, MAX_MANIFEST_BYTES)
        except FileNotFoundError:
            existing = None
        except OSError:
            return _failed(part, "UNKNOWN", "PART_MANIFEST_READ")
        if existing is not None and existing != part.manifest:
            return _failed(part, "FAILED", "PART_MANIFEST_CONFLICT")

        files = part.files()
        if existing is None:
            try:
                for relative, contents in files:
                    put_immutable(root / relative, contents)
                    sync_entry_tree(root / relative, root)
            except PartConflict:
                return _failed(part, "FAILED", "PART_DATASET_CONFLICT")
            except OSError:
                return _failed(part, "FAILED", "PART_DATASET_WRITE")
            try:
                put_immutable(path, part.manifest)
            except PartConflict:
                return _failed(part, "FAILED", "PART_MANIFEST_CONFLICT")
            except OSError:
                return _failed(part, "UNKNOWN", "PART_MANIFEST_WRITE")

        try:
            for relative, _ in files:
                sync_entry_tree(root / relative, root)
            sync_entry_tree(path, root)
            manifest = read_bytes(path, MAX_MANIFEST_BYTES)
            require(manifest == part.manifest, "PART_MANIFEST_MISMATCH")
            verified = read_part(part.part_id, manifest, lambda relative, size: read_bytes(root / relative, size))
        except (OSError, ConfigurationError):
            return _failed(part, "UNKNOWN", "PART_READBACK")
        acknowledged_at = self._clock()
        manifest_digest = digest(verified.manifest)
        receipts = tuple(
            build_receipt(
                "best_effort", bundle=bundle, status="CONFIRMED", confirmation=ConfirmationEvidence(
                    bundle.publication_id, bundle.payload_digest, manifest_digest, bundle.record_count, acknowledged_at,
                ),
            )
            for bundle in verified.bundles
        )
        return PartDelivery(part.part_id, receipts)

"""Quality authoring through an isolated installed CLI 0.3.0 candidate."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import sysconfig
import venv
from decimal import Decimal
from pathlib import Path

import pytest


pytestmark = [pytest.mark.integration, pytest.mark.runtime_qualification]
ROOT = Path(__file__).resolve().parents[3]
SCHEMA = "https://datacoolie.github.io/datacoolie/schema/0.3.0/metadata.schema.json"
RATE = "0.12345678901234567890123456789"
OVERLAY_RATE = "0.12345678901234567890123456788"


def _run(cwd: Path, *args: str | Path) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    env.pop("PYTHONPATH", None)
    env.pop("PYTHONHOME", None)
    env["PYTHONNOUSERSITE"] = "1"
    return subprocess.run(
        [os.fspath(item) for item in args],
        cwd=cwd, env=env, capture_output=True, text=True, encoding="utf-8", timeout=120,
    )


def _checked(cwd: Path, *args: str | Path) -> str:
    result = _run(cwd, *args)
    assert result.returncode == 0, result.stdout + result.stderr
    return result.stdout


@pytest.fixture(scope="module")
def installed_cli(tmp_path_factory):
    root = tmp_path_factory.mktemp("quality-cli-wheel")
    source = root / "source"
    source.mkdir()
    shutil.copytree(ROOT / "src", source / "src", ignore=shutil.ignore_patterns("__pycache__"))
    for name in ("README.md", "LICENSE"):
        shutil.copy2(ROOT / name, source / name)
    config = (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    if 'version = "0.3.0"' not in config:
        assert 'version = "0.2.0"' in config
        config = config.replace('version = "0.2.0"', 'version = "0.3.0"', 1)
    (source / "pyproject.toml").write_text(config, encoding="utf-8")

    wheels = root / "wheels"
    _checked(root, sys.executable, "-m", "build", "--wheel", "--no-isolation",
             "--outdir", wheels, source)
    wheel, = wheels.glob("datacoolie-0.3.0-*.whl")

    environment = root / "installed"
    venv.EnvBuilder(with_pip=True).create(environment)
    windows = os.name == "nt"
    executables = environment / ("Scripts" if windows else "bin")
    python = executables / ("python.exe" if windows else "python")
    dc = executables / ("dc.exe" if windows else "dc")
    _checked(root, python, "-m", "pip", "install", "--no-index", "--no-deps",
             "--disable-pip-version-check", wheel)
    site = Path(_checked(root, python, "-c", "import sysconfig; print(sysconfig.get_path('purelib'))").strip())
    # Use the already pinned workspace dependencies without installing from a network.
    # The wheel, its dist-info and the CLI entrypoint remain in the isolated environment.
    (site / "workspace-dependencies.pth").write_text(sysconfig.get_path("purelib") + "\n", encoding="utf-8")
    assert _checked(root, dc, "--version").strip() == "0.3.0"
    imported = Path(_checked(root, python, "-I", "-c", "import datacoolie; print(datacoolie.__file__)").strip())
    assert imported.is_relative_to(site)
    return dc, python


def test_installed_quality_result_validates_without_jsonschema(tmp_path, installed_cli):
    _, python = installed_cli
    _checked(tmp_path, python, "-I", "-c", """
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.modules['jsonschema'] = None
import datacoolie.quality.results as results

context = results.ResultContext(
    quality_run_id='qr', mode='standalone', assessment_name='audit', assessment_run_id='qa',
    evaluated_at=datetime(2026, 12, 6, tzinfo=timezone.utc), error_code='TARGET_UNAVAILABLE',
)
bundle = results.build_bundle(results.freeze_evidence(context, None), stage='terminal',
                              action_outcome='NOT_APPLICABLE')
assert results.project_reporting_rows(bundle).run['quality_result_schema_version'] == '1.1'
confirmation = results.ConfirmationEvidence(
    bundle.publication_id, bundle.payload_digest, 'sha256:' + 'a' * 64, bundle.record_count, context.evaluated_at,
)
receipt = results.build_receipt('best_effort', bundle=bundle, status='CONFIRMED', confirmation=confirmation)
assert receipt['payload_digest'] == bundle.payload_digest
assert not list(Path(results.__file__).parent.glob('*.schema.json'))
""")


@pytest.mark.parametrize("fmt", ["json", "yaml", "excel"])
def test_installed_quality_jsonl_partition_option_survives_artifact_build(tmp_path, installed_cli, fmt):
    dc, python = installed_cli
    project = tmp_path / "project"
    quality = _write_metadata(project)
    flows = quality.parent / "flows.json"
    document = json.loads(flows.read_text(encoding="utf-8"))
    document["connections"].append({
        "name": "results", "connection_type": "file", "format": "jsonl",
        "configure": {"base_path": str(tmp_path / "results"), "partition_by_date": False},
    })
    flows.write_text(json.dumps(document), encoding="utf-8")
    authored = json.loads(quality.read_text(encoding="utf-8"), parse_float=str)
    authored["quality_policies"][0]["publication"] = {
        "mode": "best_effort", "format": "jsonl", "destination_ref": "results",
    }
    quality.write_text(json.dumps(authored).replace(f'"{RATE}"', RATE), encoding="utf-8")
    built = _cli(tmp_path, dc, "build", "--project-dir", project, "--metadata-format", fmt)
    artifact = Path(built["build_path"])
    _cli(tmp_path, dc, "validate", "--artifact-path", artifact)
    _checked(tmp_path, python, "-I", "-c", """
import sys
from pathlib import Path
from datacoolie.metadata.file_provider import FileProvider
from datacoolie.platforms.local_platform import LocalPlatform
from datacoolie.quality.results.jsonl import JsonlResultSink

with FileProvider(metadata_base_path=sys.argv[1], platform=LocalPlatform()) as provider:
    connection = provider.get_connection_by_name('results')
    sink = JsonlResultSink(connection, Path(sys.argv[2]))
    assert sink.partition_by_date is False
    assert not sink.root.exists()
""", artifact / "dev" / "metadata", tmp_path / "recovery")


def test_installed_standalone_runner_reads_prepared_metadata(tmp_path, installed_cli):
    import polars as pl

    dc, python = installed_cli
    project = tmp_path / "project"
    _write_metadata(project)
    table = project / "tables" / "orders_a"
    pl.DataFrame({"id": [1]}, schema={"id": pl.Int64}).write_delta(table)
    built = _cli(tmp_path, dc, "build", "--project-dir", project, "--metadata-format", "json")
    artifact = Path(built["build_path"])
    _cli(tmp_path, dc, "validate", "--artifact-path", artifact)
    output = _checked(
        tmp_path, python, ROOT / "usecase-sim/runner/run.py", "--engine", "polars",
        "--platform", "local", "--metadata-source", "file", "--metadata-base-path", artifact / "dev" / "metadata",
        "--quality-assessment", "orders.audit", "--quality-version", "0",
        "--watermark-path", tmp_path / "watermarks", "--log-path", tmp_path / "logs",
    )
    (row,) = [line for line in output.splitlines() if not line.startswith("SIM_RUNTIME_TIMING=")]
    outcome = json.loads(row)
    assert outcome["verdict"] == "PASS"
    assert outcome["receipt"]["status"] == "NOT_REQUESTED"
    assert outcome["result"][0]["target"]["table"] == "orders_a"
    assert outcome["result"][0]["evaluation_scope"]["snapshot"]["version"] == 0
    assert not (tmp_path / "watermarks").exists()


def _cli(cwd: Path, dc: Path, *args: str | Path, ok: bool = True) -> dict:
    result = _run(cwd, dc, "--format", "json", *args)
    assert (result.returncode == 0) is ok, result.stdout + result.stderr
    payload = json.loads(result.stdout, parse_float=Decimal)
    assert payload["ok"] is ok, payload
    return payload.get("data", {}) if ok else payload


def _write_metadata(project: Path, *, include_assessment: bool = True) -> Path:
    metadata = project / "metadata"
    overlays = metadata / "environments"
    overlays.mkdir(parents=True)
    (project / "datacoolie.yml").write_text(
        "schema_version: 1\nproject: {name: quality-test}\n"
        "components:\n  metadata: {path: metadata}\n"
        "environments:\n  dev: {platform: local}\n",
        encoding="utf-8",
    )
    (metadata / "flows.json").write_text(json.dumps({
        "$schema": SCHEMA,
        "connections": [{"name": "local", "format": "delta", "connection_type": "lakehouse",
                         "configure": {"base_path": str(project / "tables")}}],
        "dataflows": [
            {"dataflow_id": identifier, "name": "orders", "quality": {
                "enabled": True, "profile_ref": "orders.core", "policy_ref": "orders.standard",
            }, "source": {"connection_name": "local", "table": "incoming"},
             "destination": {"connection_name": "local", "table": output}}
            for identifier, output in (("flow-a", "orders_a"), ("flow-b", "orders_b"))
        ],
        "schema_hints": [{"connection_name": "local", "table_name": "incoming",
                          "hints": [{"column_name": "id", "data_type": "bigint"}]}],
    }), encoding="utf-8")
    policy = {
        "name": "orders.standard",
        "actions": {"inline": {"action": "block"}, "standalone": {"action": "report"}},
        "row_groups": [{
            "name": "critical", "composition": {"all": ["id_required"]},
            "acceptance": {"max_invalid_row_rate": "RATE_TOKEN"},
        }],
    }
    quality = metadata / "quality.json"
    quality.write_text(json.dumps({
        "quality_profiles": [{
            "name": "orders.core",
            "checks": [{"name": "id_required", "type": "not_null", "column": "id"}],
        }],
        "quality_policies": [policy],
        "quality_assessments": [{
            "name": "orders.audit",
            "profile_ref": "orders.core",
            "policy_ref": "orders.standard",
            "target": {"connection_name": "local", "table": "orders_a"},
            "selection": {"kind": "full"},
        }] if include_assessment else [],
    }).replace('"RATE_TOKEN"', RATE), encoding="utf-8")
    (overlays / "dev.json").write_text(json.dumps({
        "quality_policies": [{"name": "orders.standard", "row_groups": policy["row_groups"]}],
    }).replace('"RATE_TOKEN"', OVERLAY_RATE), encoding="utf-8")
    return quality


@pytest.mark.parametrize(("layout", "fmt"), [
    ("single", "json"), ("split", "yaml"), ("preserve", "preserve"),
])
def test_installed_cli_quality_build_round_trips(tmp_path, installed_cli, layout, fmt):
    dc, python = installed_cli
    project = tmp_path / "project"
    include_assessment = layout != "preserve"
    quality = _write_metadata(project, include_assessment=include_assessment)
    if layout == "preserve":
        quality_dir = quality.parent / "quality"
        quality_dir.mkdir()
        authored = json.loads(quality.read_text(encoding="utf-8"), parse_float=str)
        for section, values in authored.items():
            shard = quality_dir / f"{section.removeprefix('quality_')}.json"
            shard.write_text(
                json.dumps({section: values}).replace(f'"{RATE}"', RATE), encoding="utf-8",
            )
        profiles = quality_dir / "profiles.json"
        _cli(tmp_path, dc, "metadata", "convert", "--input", profiles, "--output", profiles.with_suffix(".yml"))
        profiles.unlink()
        quality.unlink()
        overlay_path = project / "metadata" / "environments" / "dev.json"
        overlay = json.loads(overlay_path.read_text(encoding="utf-8"), parse_float=str)
        overlay["quality_profiles"] = [{
            "name": "added-by-overlay",
            "checks": [{"name": "required", "type": "required_column", "column": "id"}],
        }]
        overlay_path.write_text(
            json.dumps(overlay).replace(f'"{OVERLAY_RATE}"', OVERLAY_RATE), encoding="utf-8",
        )

    _cli(tmp_path, dc, "validate", "--project-dir", project)
    inspected = _cli(tmp_path, dc, "inspect", "metadata", "--project-dir", project, "--env", "dev",
                     "--section", "quality_policies", "--full")
    assert inspected["items"][0]["row_groups"][0]["acceptance"]["max_invalid_row_rate"] == Decimal(OVERLAY_RATE)
    built = _cli(tmp_path, dc, "build", "--project-dir", project, "--metadata-layout", layout,
                 "--metadata-format", fmt)
    artifact = Path(built["build_path"])
    _cli(tmp_path, dc, "validate", "--artifact-path", artifact)
    metadata_root = artifact / "dev" / "metadata"
    if layout == "preserve":
        assert (metadata_root / "quality" / "profiles.yml").is_file()
        assert (metadata_root / "quality" / "policies.json").is_file()
        assert (metadata_root / "quality" / "assessments.json").is_file()
    # Handoff only the already selected metadata, under an ordinary pathname.
    prepared = tmp_path / "prepared"
    shutil.copytree(metadata_root, prepared)
    _checked(tmp_path, python, "-I", "-c", _ARTIFACT_PROBE, prepared,
             OVERLAY_RATE, str(int(include_assessment)), layout)
    if layout == "single":
        _checked(tmp_path, python, "-I", "-c", _REFRESH_PROBE, dc, project,
                 artifact / "dev", built["build_id"], OVERLAY_RATE)


def test_installed_cli_quality_codec_round_trips_through_xlsx(tmp_path, installed_cli):
    dc, _ = installed_cli
    quality = _write_metadata(tmp_path / "project")
    yaml_path = tmp_path / "quality.yml"
    xlsx = tmp_path / "quality.xlsx"
    json_path = tmp_path / "roundtrip.json"
    _cli(tmp_path, dc, "metadata", "convert", "--input", quality, "--output", yaml_path)
    _cli(tmp_path, dc, "metadata", "convert", "--input", yaml_path, "--output", xlsx)
    _cli(tmp_path, dc, "metadata", "convert", "--input", xlsx, "--output", json_path)
    original = json.loads(quality.read_text(encoding="utf-8"), parse_float=Decimal)
    assert json.loads(json_path.read_text(encoding="utf-8"), parse_float=Decimal) == original

    flows = quality.with_name("flows.json")
    expected = json.loads(flows.read_text(encoding="utf-8"))
    expected["dataflows"][0]["quality"] = {"enabled": False}
    flows.write_text(json.dumps(expected), encoding="utf-8")
    flows_workbook = tmp_path / "flows.xlsx"
    restored = tmp_path / "flows-restored.json"
    _cli(tmp_path, dc, "metadata", "convert", "--input", flows, "--output", flows_workbook)
    _cli(tmp_path, dc, "metadata", "convert", "--input", flows_workbook, "--output", restored)
    assert json.loads(restored.read_text(encoding="utf-8")) == expected


def test_installed_cli_rejects_lossful_xlsx_without_publishing(tmp_path, installed_cli):
    dc, _ = installed_cli
    project = tmp_path / "project"
    quality = _write_metadata(project)
    xlsx = tmp_path / "protected.xlsx"
    xlsx.write_bytes(b"existing file")
    extra = tmp_path / "extension.json"
    extra.write_text('{"quality_assessments":[],"extensions":{"tenant":"demo"}}', encoding="utf-8")
    refused = _cli(tmp_path, dc, "metadata", "convert", "--input", extra,
                   "--output", xlsx, "--overwrite", ok=False)
    assert "changed semantic content" in refused["error"]["message"]
    assert xlsx.read_bytes() == b"existing file"

    document = json.loads(quality.read_text(encoding="utf-8"), parse_float=str)
    document["quality_profiles"][0]["checks"].append({
        "name": "large", "type": "accepted_values", "column": "id",
        "monitoring_only": True, "values": ["a" * 32_767],
    })
    quality.write_text(json.dumps(document).replace(f'"{RATE}"', RATE), encoding="utf-8")
    refused = _cli(
        tmp_path, dc, "metadata", "convert", "--input", quality,
        "--output", xlsx, "--overwrite", ok=False,
    )
    assert "quality_profiles row 2, column checks" in refused["error"]["message"]
    assert xlsx.read_bytes() == b"existing file"
    assert list(tmp_path.glob(".protected.tmp-*")) == []

    args = ("build", "--project-dir", project, "--metadata-format", "excel")
    refused = _cli(tmp_path, dc, *args, "--dry-run", ok=False)
    assert "quality_profiles row 2, column checks" in refused["error"]["message"]
    assert not (project / ".builds").exists()
    build = _cli(tmp_path, dc, "build", "--project-dir", project)
    current = Path(build["current_path"])
    before = (current / "manifest.json").read_bytes()
    refused = _cli(tmp_path, dc, *args, ok=False)
    assert "quality_profiles row 2, column checks" in refused["error"]["message"]
    assert (current / "manifest.json").read_bytes() == before
    assert not list((project / ".builds" / "artifacts").glob(".staging-*"))


@pytest.mark.parametrize(("layout", "fmt"), [("single", "excel"), ("split", "excel"), ("preserve", "preserve")])
def test_installed_cli_quality_xlsx_builds_and_stops_before_source(tmp_path, installed_cli, layout, fmt):
    dc, python = installed_cli
    project = tmp_path / "project"
    quality = _write_metadata(project, include_assessment=False)
    flow_file = quality.with_name("flows.json")
    if layout == "preserve":
        # Bind the flows through the environment overlay after their input workbook is authored.
        flows = json.loads(flow_file.read_text(encoding="utf-8"))
        overlay_path = quality.parent / "environments" / "dev.json"
        override = json.loads(overlay_path.read_text(encoding="utf-8"), parse_float=str)
        override["dataflows"] = [
            {"dataflow_id": flow["dataflow_id"], "quality": flow.pop("quality")}
            for flow in flows["dataflows"]
        ]
        flow_file.write_text(json.dumps(flows), encoding="utf-8")
        overlay_path.write_text(json.dumps(override).replace(f'"{OVERLAY_RATE}"', OVERLAY_RATE), encoding="utf-8")
        _cli(tmp_path, dc, "metadata", "convert", "--input", flow_file, "--output", flow_file.with_suffix(".xlsx"))
        flow_file.unlink()

    _cli(tmp_path, dc, "validate", "--project-dir", project)
    args = ("build", "--project-dir", project, "--metadata-layout", layout, "--metadata-format", fmt)
    preview = _cli(tmp_path, dc, *args, "--dry-run")
    assert preview["plan"]["components"]["metadata"]["quality_excel_round_trip_preflight"] is True
    assert not (project / ".builds").exists()
    built = _cli(tmp_path, dc, *args)
    artifact = Path(built["build_path"])
    _cli(tmp_path, dc, "validate", "--artifact-path", artifact)
    root = artifact / "dev" / "metadata"
    files = {item.name for item in root.iterdir()}
    assert files == {
        "single": {"metadata.xlsx"},
        "split": {"connections.xlsx", "metadata.xlsx", "schema_hints.xlsx"},
        "preserve": {"flows.xlsx", "quality.json"},
    }[layout]
    _checked(tmp_path, python, "-I", "-X", "utf8", "-c", _XLSX_PREFLIGHT_PROBE, root,
             "flows.xlsx" if layout == "preserve" else "metadata.xlsx", OVERLAY_RATE, SCHEMA)
    if layout == "preserve":
        override["dataflows"][0]["quality"] = {"enabled": False, "profile_ref": "x" * 32_767}
        overlay_path.write_text(json.dumps(override).replace(f'"{OVERLAY_RATE}"', OVERLAY_RATE), encoding="utf-8")
        refused = _cli(tmp_path, dc, *args, "--dry-run", ok=False)
        assert "flows.xlsx" in refused["error"]["message"]
        assert "dataflows row 2, column quality" in refused["error"]["message"]


_XLSX_PREFLIGHT_PROBE = """
from decimal import Decimal
from pathlib import Path
import sys
from unittest.mock import patch

from datacoolie.core.models.run_config import DataCoolieRunConfig, ReplayConfig
from datacoolie.engines.polars_engine import PolarsEngine
from datacoolie.metadata.file_provider import FileProvider
from datacoolie.orchestration.driver import DataCoolieDriver
from datacoolie.platforms.local_platform import LocalPlatform
from datacoolie.project.documents import decode_file

root, workbook, rate, marker = sys.argv[1:]
document = decode_file(Path(root) / workbook)
assert document['$schema'] == marker
assert all(flow['quality']['enabled'] is True for flow in document['dataflows'])
platform = LocalPlatform()
for dry_run in (False, True):
    provider = FileProvider(metadata_base_path=root, platform=platform)
    engine = PolarsEngine(platform=platform)
    with provider, DataCoolieDriver(engine=engine, metadata_provider=provider,
                                  config=DataCoolieRunConfig(dry_run=dry_run),
                                  state_base_path=str(Path.cwd() / 'state')) as driver:
        flow = provider.get_dataflow_by_id('flow-a')
        assert flow.quality.enabled is True
        assert provider._data['quality_assessments'] == []
        policy = provider._data['quality_policies'][0]
        assert policy['row_groups'][0]['acceptance']['max_invalid_row_rate'] == Decimal(rate)
        replay = ReplayConfig(start='2025-01-01', end='2025-01-03', chunk_column='id', chunk_interval={'days': 1})
        with (patch.object(driver, '_create_source_reader') as source,
              patch.object(driver, '_create_destination_writer') as writer,
              patch.object(driver, '_run_single_pipeline') as pipeline):
            etl = driver.run_dataflow()
            replay_result = driver.run_replay(flow, replay)
            source.assert_not_called()
            writer.assert_not_called()
            pipeline.assert_not_called()
        assert (etl.total, etl.failed, etl.succeeded) == (2, 2, 0), etl.errors
        assert (replay_result.total, replay_result.failed, replay_result.succeeded) == (1, 1, 0), replay_result.errors
        assert 'Enabled Quality is not supported for standard ETL' in etl.errors['flow-a'], etl.errors
        assert 'Enabled Quality is not supported for replay' in replay_result.errors['flow-a'], replay_result.errors
"""


_ARTIFACT_PROBE = """
from decimal import Decimal
from pathlib import Path
import sys

from datacoolie.metadata.file_provider import FileProvider
from datacoolie.platforms.local_platform import LocalPlatform

root, rate, include_assessment, layout = sys.argv[1:]
with FileProvider(metadata_base_path=root, platform=LocalPlatform()) as provider:
    first = provider.get_dataflow_by_id("flow-a")
    second = provider.get_dataflow_by_id("flow-b")
    assert first.name == second.name == "orders"
    assert first.dataflow_id != second.dataflow_id
    assert first.quality.policy_ref == "orders.standard"
    assert any(hint.column_name == "id" for hint in first.transform.schema_hints)
    metadata = provider._data
    assert len(metadata["quality_assessments"]) == int(include_assessment)
    if layout == "preserve":
        assert {profile["name"] for profile in metadata["quality_profiles"]} == {
            "orders.core", "added-by-overlay",
        }
    assert metadata["quality_policies"][0]["row_groups"][0]["acceptance"]["max_invalid_row_rate"] == Decimal(rate)
    provider.clear_cache()
    assert provider.get_dataflow_by_id("flow-a").quality == first.quality
"""


_REFRESH_PROBE = """
from decimal import Decimal
import json
from pathlib import Path
import subprocess
import sys

from datacoolie.metadata.file_provider import FileProvider
from datacoolie.platforms.local_platform import LocalPlatform

dc, project, root, build_id, rate = sys.argv[1:]
with FileProvider(metadata_base_path=str(Path(root) / "metadata"), platform=LocalPlatform()) as old:
    old.initialize()
    assert old._data["quality_profiles"][0]["checks"][0]["column"] == "id"
    overlay = Path(project) / "metadata" / "environments" / "dev.json"
    authored = json.loads(overlay.read_text(encoding="utf-8"), parse_float=str)
    authored["quality_profiles"] = [{
        "name": "orders.core",
        "checks": [{"name": "id_required", "type": "not_null", "column": "order_id"}],
    }]
    overlay.write_text(json.dumps(authored).replace(f'"{rate}"', rate), encoding="utf-8")
    built = subprocess.run([dc, "--format", "json", "build", "--project-dir", project],
                           check=True, capture_output=True, text=True, encoding="utf-8")
    artifact = json.loads(built.stdout)["data"]
    assert artifact["build_id"] != build_id
    subprocess.run([dc, "--format", "json", "validate", "--artifact-path", artifact["build_path"]],
                   check=True, capture_output=True)
    with FileProvider(metadata_base_path=str(Path(artifact["build_path"]) / "dev" / "metadata"),
                      platform=LocalPlatform()) as new:
        assert new.get_dataflow_by_id("flow-a").quality.profile_ref == "orders.core"
        assert new._data["quality_policies"][0]["row_groups"][0]["acceptance"]["max_invalid_row_rate"] == Decimal(rate)
        assert new._data["quality_profiles"][0]["checks"][0]["column"] == "order_id"
    old.clear_cache()
    assert old.get_dataflow_by_id("flow-a").quality.profile_ref == "orders.core"
    assert old._data["quality_profiles"][0]["checks"][0]["column"] == "id"
"""

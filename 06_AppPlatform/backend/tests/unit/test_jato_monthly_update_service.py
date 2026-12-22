import hashlib
import json
from pathlib import Path

import pandas as pd
import pytest
from fastapi import HTTPException

from app.services import jato_monthly_update_service


def _configure_raw_roots(
    tmp_path: Path,
    monkeypatch,
    *,
    active_baseline_name: str | None = None,
    archived_baseline_name: str | None = None,
) -> tuple[Path, Path, Path]:
    project_root = tmp_path / "project"
    raw_root = project_root / "01_RAW_DATA"
    baseline_root = raw_root / "baseline"
    history_root = raw_root / "historyDataArchive"

    monkeypatch.setattr(jato_monthly_update_service, "PROJECT_ROOT", project_root)
    monkeypatch.setattr(jato_monthly_update_service, "RAW_DATA_ROOT", raw_root)
    monkeypatch.setattr(jato_monthly_update_service, "BASELINE_ROOT", baseline_root)
    monkeypatch.setattr(jato_monthly_update_service, "PATCHES_ROOT", raw_root / "patches")
    monkeypatch.setattr(
        jato_monthly_update_service, "HISTORY_ARCHIVE_ROOT", history_root
    )

    baseline_root.mkdir(parents=True, exist_ok=True)
    (history_root / "baseline").mkdir(parents=True, exist_ok=True)

    baseline_path = baseline_root / (
        active_baseline_name or "JATO-2026.2-full-baseline.xlsx"
    )
    archive_path = (history_root / "baseline") / (
        archived_baseline_name or "JATO-2026.1-full-baseline.xlsx"
    )

    if active_baseline_name is not None:
        baseline_path.write_bytes(b"active-baseline")
    if archived_baseline_name is not None:
        archive_path.write_bytes(b"archived-baseline")

    return project_root, baseline_path, archive_path


def _approve_candidate_state(state: dict[str, object]) -> None:
    artifacts = state.get("artifacts")
    assert isinstance(artifacts, dict)
    active_base_fingerprint = jato_monthly_update_service._active_dataset_version()
    state["activeBaseFingerprint"] = active_base_fingerprint
    state["reviewApproval"] = {
        "decision": "approved",
        "reviewedAt": "2026-07-20T00:00:00+00:00",
        "reviewedBy": "tester",
        "candidateFingerprint": jato_monthly_update_service._candidate_fingerprint_id(artifacts),
        "activeBaseFingerprint": active_base_fingerprint,
        "note": None,
    }


def _ready_full_batch_ingest_digest(
    *,
    month: str,
    file_sha256: str = "a" * 64,
    size_bytes: int = 9,
    countries: list[str] | None = None,
) -> dict[str, object]:
    country_scope = countries or ["瑞典"]
    country_latest_months = {
        country: month
        for country in country_scope
    }
    return {
        "schemaVersion": 1,
        "status": "ready",
        "fileSha256": file_sha256,
        "sizeBytes": size_bytes,
        "sheetName": "Data Export",
        "route": "full_batch",
        "candidateScope": "full_candidate",
        "countries": country_scope,
        "countryLatestMonths": country_latest_months,
        "activeLatestMonths": {
            country: "2026-02"
            for country in country_scope
        },
        "latestMonth": month,
        "dataRowCount": len(country_scope),
        "advancedCountries": country_scope,
        "unchangedCountries": [],
        "regressedCountries": [],
        "activeDatasetVersion": "active-test-version",
        "blockers": [],
        "warnings": [],
    }


def _attach_full_batch_ingest_digest(
    state: dict[str, object],
    *,
    month: str,
    countries: list[str] | None = None,
) -> None:
    digest = _ready_full_batch_ingest_digest(
        month=month,
        countries=countries,
    )
    country_scope = list(digest["countries"])
    country_latest_months = dict(digest["countryLatestMonths"])
    state["ingestDigest"] = digest
    state["activeBaseFingerprint"] = digest["activeDatasetVersion"]
    state["uploadInspection"] = {
        "sheetName": digest["sheetName"],
        "countries": country_scope,
        "countryLatestMonths": country_latest_months,
        "latestMonth": month,
        "dataRowCount": len(country_scope),
    }


def test_detect_latest_month_from_upload_uses_last_non_empty_month(tmp_path: Path) -> None:
    upload_path = tmp_path / "patch.xlsx"
    pd.DataFrame(
        {
            "国家": ["德国", "波兰"],
            "2026 Jan": [1, 2],
            "2026 Feb": [0, None],
            "2026 Mar": [None, 3],
        }
    ).to_excel(upload_path, index=False, sheet_name="Data Export")

    detected = jato_monthly_update_service._detect_latest_month_from_upload(upload_path)

    assert detected == "2026-03"


def test_inspect_upload_scope_uses_data_export_instead_of_first_sheet(
    tmp_path: Path,
) -> None:
    upload_path = tmp_path / "Czech-Denmark-2026-06.xlsx"
    with pd.ExcelWriter(upload_path, engine="openpyxl") as writer:
        pd.DataFrame(
            {
                "车型类别": ["国家", "捷克", "丹麦"],
                "(多项)": ["求和项:YTD 2026 (Jun)", 10, 20],
            }
        ).to_excel(writer, index=False, sheet_name="Summary")
        pd.DataFrame(
            {
                "国家": ["捷克", "丹麦"],
                "Model": ["A", "B"],
                "2026 May": [1, 2],
                "2026 Jun": [3, 0],
            }
        ).to_excel(writer, index=False, sheet_name="Data Export")

    inspection = jato_monthly_update_service._inspect_upload_scope(upload_path)

    assert inspection["countries"] == ["捷克", "丹麦"]
    assert inspection["latestMonth"] == "2026-06"
    assert inspection["countryLatestMonths"] == {
        "捷克": "2026-06",
        "丹麦": "2026-06",
    }
    assert inspection["dataRowCount"] == 2


def test_regional_upload_in_national_mode_points_to_regional_import(tmp_path: Path) -> None:
    path = tmp_path / "patch.xlsx"
    frame = pd.DataFrame(
        {
            "Countries": ["Switzerland"],
            "Region level 1": ["Zuerich"],
            "Vehicle/Volumes type": ["Cars registrations"],
            "2026 Nov": [2],
        }
    )
    frame.to_excel(path, index=False, sheet_name="Data Export")
    with pytest.raises(RuntimeError, match="瑞士分州"):
        jato_monthly_update_service._inspect_upload_scope(path)
    frame.assign(country="Switzerland").to_excel(path, index=False, sheet_name="Data Export")
    with pytest.raises(RuntimeError, match="瑞士分州"):
        jato_monthly_update_service._inspect_upload_scope(path)
    digest = jato_monthly_update_service._build_upload_ingest_digest(
        path=path, file_sha256="b" * 64, size_bytes=path.stat().st_size,
    )
    assert digest["route"] == "swiss_regions"

    # A normal national patch can carry other regional attributes.
    frame.rename(columns={"Countries": "国家"}).to_excel(path, index=False, sheet_name="Data Export")
    assert jato_monthly_update_service._inspect_upload_scope(path)["countries"] == ["Switzerland"]


@pytest.mark.parametrize(
    ("role", "second_country", "second_alias", "expected"),
    [
        ("admin", "Switzerland", "瑞士", 200),
        ("editor", "Switzerland", "瑞士", 403),
        ("admin", "Austria", "奥地利", 422),
        ("admin", "Switzerland", "奥地利", 422),
    ],
)
def test_chunked_upload_detects_swiss_content_and_never_queues_national_job(
    tmp_path: Path, monkeypatch, role: str, second_country: str, second_alias: str, expected: int,
) -> None:
    from app.services import swiss_regions

    monthly = jato_monthly_update_service
    monkeypatch.setattr(monthly, "MONTHLY_UPDATE_JOB_ROOT", tmp_path / "jobs")
    monkeypatch.setattr(swiss_regions, "ROOT", tmp_path / "swiss")
    monkeypatch.setattr(monthly, "_launch_upload_digest_process", lambda _upload_id: 4242)
    monkeypatch.setattr(monthly, "_capture_active_digest_snapshot", lambda _: pytest.fail("national digest"))
    monkeypatch.setattr(monthly, "_queue_monthly_update_job_from_stored_upload", lambda **_: pytest.fail("national job"))
    path = tmp_path / "national-patch.xlsx"
    pd.DataFrame({
        "Vehicle/Volumes type": ["Cars registrations"] * 2,
        "Countries": ["Switzerland", second_country],
        "国家": ["瑞士", second_alias],
        "Region level 1": ["Aargau", "Berne"],
        "2026 Nov": [2, 4],
    }).to_excel(path, index=False, sheet_name="Data Export")
    content = path.read_bytes()
    upload_id = monthly.initiate_jato_monthly_update_upload(
        filename=path.name, size_bytes=len(content), resume_key="new", triggered_by="tester",
    )["uploadId"]
    monthly.upload_jato_monthly_update_chunk(
        upload_id=upload_id, part_number=1, content=content,
        chunk_sha256=hashlib.sha256(content).hexdigest(), requested_by="tester", requested_role=role,
    )
    monthly.complete_jato_monthly_update_upload(upload_id=upload_id, requested_by="tester", requested_role=role)
    monkeypatch.setenv("APP_JATO_DIGEST_ATTEMPT_ID", monthly._load_upload_session(upload_id)["digestAttempt"]["attemptId"])
    digested = monthly.run_jato_monthly_update_upload_digest(upload_id)
    assert digested["ingestDigest"]["route"] == "swiss_regions"

    def route():
        return monthly.create_jato_monthly_update_job_from_upload(
            upload_id=upload_id, triggered_by="tester", triggered_role=role,
        )

    if expected == 200:
        result = route()
        assert result["swissPreview"]["added"] == ["2026-11"]
        assert route() == result
        assert monthly._load_upload_session(upload_id)["status"] == "consumed"
    else:
        with pytest.raises(HTTPException) as issue:
            route()
        assert issue.value.status_code == expected
        assert not (swiss_regions.ROOT / "preview.json").exists()
        assert monthly._load_upload_session(upload_id)["status"] == "invalid"
    assert not (swiss_regions.ROOT / "registrations.json").exists()
    assert not monthly._active_upload_session_payloads()


def test_detect_partial_country_upload_uses_active_partition_scope(
    tmp_path: Path, monkeypatch
) -> None:
    project_root = tmp_path / "project"
    partition_root = project_root / "04_Processed_data" / "partitioned_dataset_v1"
    for encoded_country in ("%E6%8D%B7%E5%85%8B", "%E4%B8%B9%E9%BA%A6", "%E5%BE%B7%E5%9B%BD"):
        (partition_root / f"国家={encoded_country}").mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(jato_monthly_update_service, "PROJECT_ROOT", project_root)

    upload_path = tmp_path / "partial.xlsx"
    pd.DataFrame(
        {
            "国家": ["捷克", "丹麦"],
            "2026 May": [1, 2],
            "2026 Jun": [3, 4],
        }
    ).to_excel(upload_path, index=False, sheet_name="Data Export")

    inspection = jato_monthly_update_service._detect_partial_country_upload(upload_path)

    assert inspection is not None
    assert inspection["countries"] == ["捷克", "丹麦"]
    assert inspection["latestMonth"] == "2026-06"


def test_partial_country_streaming_cli_args_preserves_legacy_xls_path(
    tmp_path: Path,
) -> None:
    active_paths = {
        "parquet": tmp_path / "missing.parquet",
        "partition": tmp_path / "missing-partitions",
    }

    args = jato_monthly_update_service._partial_country_streaming_cli_args(
        upload_suffix=".xls",
        active_paths=active_paths,
    )

    assert args == []


def test_partial_country_streaming_cli_args_binds_xlsx_to_active_schema(
    tmp_path: Path,
) -> None:
    active_parquet = tmp_path / "active.parquet"
    pd.DataFrame(
        {"国家": ["捷克"], "2026 May": pd.Series([1], dtype="int64")}
    ).to_parquet(active_parquet, index=False)
    active_paths = {
        "parquet": active_parquet,
        "partition": tmp_path / "missing-partitions",
    }

    args = jato_monthly_update_service._partial_country_streaming_cli_args(
        upload_suffix=".xlsx",
        active_paths=active_paths,
    )

    assert args == [
        "--streaming-xlsx",
        "--schema-from-parquet",
        str(active_parquet.resolve()),
    ]


def test_allocate_batch_id_increments_existing_revisions(
    tmp_path: Path, monkeypatch
) -> None:
    project_root = tmp_path / "project"
    patch_root = project_root / "01_RAW_DATA" / "patches"
    job_root = project_root / "04_Processed_data" / "ops" / "jato_monthly_update_jobs"
    monkeypatch.setattr(jato_monthly_update_service, "PROJECT_ROOT", project_root)
    monkeypatch.setattr(jato_monthly_update_service, "PATCHES_ROOT", patch_root)
    monkeypatch.setattr(jato_monthly_update_service, "MONTHLY_UPDATE_JOB_ROOT", job_root)

    (patch_root / "2026-03-r1").mkdir(parents=True, exist_ok=True)
    stored_path = job_root / "jato-update-existing" / "uploads" / "patch.xlsx"
    stored_path.parent.mkdir(parents=True, exist_ok=True)
    stored_path.write_bytes(b"fake")
    existing_state = jato_monthly_update_service._prepare_initial_job_state(
        job_id="jato-update-existing",
        month="2026-03",
        batch_id="2026-03-r2",
        triggered_by="tester",
        upload_filename="patch.xlsx",
        stored_upload_path=stored_path,
    )
    jato_monthly_update_service._persist_job_state(existing_state)

    allocated = jato_monthly_update_service._allocate_batch_id("2026-03")

    assert allocated == "2026-03-r3"


def test_parse_plan_markdown_extracts_commands_and_artifacts(tmp_path: Path) -> None:
    plan_path = tmp_path / "monthly_update_plan.md"
    plan_path.write_text(
        "\n".join(
            [
                "# 2026-03 月度更新计划",
                "",
                "- 数据月: 2026-03",
                "- 批次: 2026-03-r1",
                "- 对比: 2026-02_vs_2026-03-r1",
                "- baseline: 01_RAW_DATA/baseline/JATO-2026.2-full-baseline.xlsx",
                "- patch: 01_RAW_DATA/patches/2026-03-r1/JATO-2026.3-partial.xlsx",
                "",
                "## 步骤 1 · Raw Compare",
                "",
                "```bash",
                "python 03_Scripts/raw_compare_review.py --old 01_RAW_DATA/baseline/JATO-2026.2-full-baseline.xlsx --new 01_RAW_DATA/patches/2026-03-r1/JATO-2026.3-partial.xlsx --allow-missing-countries --output-dir 04_Processed_data/reviews/raw_compare/2026-02_vs_2026-03-r1",
                "```",
                "",
                "## 步骤 2 · Candidate Refresh",
                "",
                "```bash",
                "python 03_Scripts/data_pipeline/run_data_refresh_job.py --baseline-input 01_RAW_DATA/baseline/JATO-2026.2-full-baseline.xlsx --patch-input-files 01_RAW_DATA/patches/2026-03-r1/JATO-2026.3-partial.xlsx --output 04_Processed_data/staging/2026-03-r1-mixed/jato_full_archive.parquet --manifest 04_Processed_data/staging/2026-03-r1-mixed/manifest.json --partition-output 04_Processed_data/staging/2026-03-r1-mixed/partitioned_dataset_v1 --report 04_Processed_data/staging/2026-03-r1-mixed/refresh_job_report.json --fingerprint 04_Processed_data/staging/2026-03-r1-mixed/dataset_fingerprint.json --summaries-output 04_Processed_data/staging/2026-03-r1-mixed/summaries --incremental --skip-benchmark",
                "```",
            ]
        ),
        encoding="utf-8",
    )

    parsed = jato_monthly_update_service._parse_plan_markdown(plan_path)

    assert parsed["month"] == "2026-03"
    assert parsed["batchId"] == "2026-03-r1"
    assert parsed["compareId"] == "2026-02_vs_2026-03-r1"
    assert parsed["baselinePath"] == "01_RAW_DATA/baseline/JATO-2026.2-full-baseline.xlsx"
    assert parsed["patchPath"] == "01_RAW_DATA/patches/2026-03-r1/JATO-2026.3-partial.xlsx"
    assert parsed["reviewDir"] == "04_Processed_data/reviews/raw_compare/2026-02_vs_2026-03-r1"
    assert parsed["rawCompareReportPath"] == "04_Processed_data/reviews/raw_compare/2026-02_vs_2026-03-r1/raw_compare_report.json"
    assert parsed["refreshReportPath"] == "04_Processed_data/staging/2026-03-r1-mixed/refresh_job_report.json"
    assert parsed["manifestPath"] == "04_Processed_data/staging/2026-03-r1-mixed/manifest.json"
    assert parsed["fingerprintPath"] == "04_Processed_data/staging/2026-03-r1-mixed/dataset_fingerprint.json"
    assert parsed["summariesOutputPath"] == "04_Processed_data/staging/2026-03-r1-mixed/summaries"


def test_summarize_raw_compare_report_counts_findings() -> None:
    summary = jato_monthly_update_service._summarize_raw_compare_report(
        {
            "compareId": "2026-02_vs_2026-03",
            "decisionSuggestion": "manual_review_required",
            "compareKeyMode": "auto",
            "compareKeyColumns": ["国家", "MakeModel"],
            "reviewFindings": [
                {"severity": "blocker"},
                {"severity": "review"},
                {"severity": "review"},
                {"severity": "info"},
            ],
            "countryFreshnessSummary": [
                {"freshnessStatus": "advanced"},
                {"freshnessStatus": "advanced"},
                {"freshnessStatus": "regressed"},
                {"freshnessStatus": "new_country"},
                {"freshnessStatus": "missing_in_candidate"},
            ],
            "countryScopeSummary": {
                "addedCountries": ["挪威", "丹麦"],
                "removedCountries": ["芬兰"],
            },
        }
    )

    assert summary == {
        "compareId": "2026-02_vs_2026-03",
        "decisionSuggestion": "manual_review_required",
        "compareKeyMode": "auto",
        "compareKeyColumns": ["国家", "MakeModel"],
        "blockerCount": 1,
        "reviewCount": 2,
        "infoCount": 1,
        "advancedCountryCount": 2,
        "regressedCountryCount": 1,
        "newCountryCount": 1,
        "missingCountryCount": 1,
        "addedCountryCount": 2,
        "removedCountryCount": 1,
    }


def test_serialize_job_state_includes_log_tail(tmp_path: Path, monkeypatch) -> None:
    job_root = tmp_path / "jobs"
    monkeypatch.setattr(
        jato_monthly_update_service,
        "MONTHLY_UPDATE_JOB_ROOT",
        job_root,
    )

    job_id = "jato-update-1234abcd"
    log_path = job_root / job_id / "job.log"
    log_path.parent.mkdir(parents=True, exist_ok=True)
    log_path.write_text("line1\nline2\nline3\n", encoding="utf-8")

    payload = {
        "jobId": job_id,
        "month": "2026-03",
        "status": "running",
        "phase": "refresh",
        "triggeredBy": "analyst",
        "createdAt": "2026-04-13T00:00:00+00:00",
        "updatedAt": "2026-04-13T00:01:00+00:00",
        "startedAt": "2026-04-13T00:00:10+00:00",
        "finishedAt": None,
        "error": None,
        "upload": {"originalFilename": "input.xlsx"},
        "plan": {"path": "01_RAW_DATA/patches/2026-03/monthly_update_plan.md"},
        "artifacts": {"refreshReportPath": "04_Processed_data/staging/2026-03-mixed/refresh_job_report.json"},
        "summaries": {"refresh": {"jobStatus": "running"}},
        "logPath": "04_Processed_data/ops/jato_monthly_update_jobs/jato-update-1234abcd/job.log",
    }

    item = jato_monthly_update_service._serialize_job_state(
        payload,
        include_log_tail=True,
    )

    assert item["jobId"] == job_id
    assert item["logTail"] == "line1\nline2\nline3"
    assert item["artifacts"] == {
        "refreshReportPath": "04_Processed_data/staging/2026-03-mixed/refresh_job_report.json"
    }


def _write_plan(project_root: Path, month: str, compare_id: str) -> None:
    plan_path = (
        project_root / "01_RAW_DATA" / "patches" / month / "monthly_update_plan.md"
    )
    plan_path.parent.mkdir(parents=True, exist_ok=True)
    plan_path.write_text(
        "\n".join(
            [
                f"# {month} 月度更新计划",
                "",
                f"- 数据月: {month}",
                f"- 批次: {month}",
                f"- 对比: {compare_id}",
                "- baseline: 01_RAW_DATA/baseline/JATO-2026.2-full-baseline.xlsx",
                f"- patch: 01_RAW_DATA/patches/{month}/JATO-2026.3-partial.xlsx",
                "",
                "## 步骤 1 · Raw Compare",
                "",
                "```bash",
                f"python 03_Scripts/raw_compare_review.py --old 01_RAW_DATA/baseline/JATO-2026.2-full-baseline.xlsx --new 01_RAW_DATA/patches/{month}/JATO-2026.3-partial.xlsx --allow-missing-countries --output-dir 04_Processed_data/reviews/raw_compare/{compare_id}",
                "```",
                "",
                "## 步骤 2 · Candidate Refresh",
                "",
                "```bash",
                f"python 03_Scripts/data_pipeline/run_data_refresh_job.py --baseline-input 01_RAW_DATA/baseline/JATO-2026.2-full-baseline.xlsx --patch-input-files 01_RAW_DATA/patches/{month}/JATO-2026.3-partial.xlsx --output 04_Processed_data/staging/{month}-mixed/jato_full_archive.parquet --manifest 04_Processed_data/staging/{month}-mixed/manifest.json --partition-output 04_Processed_data/staging/{month}-mixed/partitioned_dataset_v1 --report 04_Processed_data/staging/{month}-mixed/refresh_job_report.json --fingerprint 04_Processed_data/staging/{month}-mixed/dataset_fingerprint.json --summaries-output 04_Processed_data/staging/{month}-mixed/summaries --incremental --skip-benchmark",
                "```",
            ]
        ),
        encoding="utf-8",
    )


def _write_dataset_parquet(path: Path, rows: list[dict[str, object]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(rows).to_parquet(path, index=False)


def _attach_staged_summaries_bundle(
    *,
    state: dict[str, object],
    project_root: Path,
    staging_root: Path,
    candidate_rows: int,
) -> Path:
    artifacts = state.get("artifacts")
    assert isinstance(artifacts, dict)
    candidate_manifest_path = project_root / str(artifacts["manifestPath"])
    candidate_manifest = json.loads(
        candidate_manifest_path.read_text(encoding="utf-8")
    )
    candidate_manifest["rows"] = candidate_rows
    candidate_manifest_path.write_text(
        json.dumps(candidate_manifest),
        encoding="utf-8",
    )

    summaries_root = staging_root / "summaries"
    summary_frame = pd.DataFrame(
        [{"country": "瑞典", "month": "2026 Mar", "sales": 12}]
    )
    csv_path = summaries_root / "country_monthly_sales_summary.csv"
    parquet_path = summaries_root / "country_monthly_sales_summary.parquet"
    summaries_root.mkdir(parents=True, exist_ok=True)
    summary_frame.to_csv(csv_path, index=False)
    summary_frame.to_parquet(parquet_path, index=False)

    relative_csv = csv_path.relative_to(project_root).as_posix()
    relative_parquet = parquet_path.relative_to(project_root).as_posix()
    relative_manifest = candidate_manifest_path.relative_to(project_root).as_posix()
    relative_candidate = (
        project_root / str(artifacts["stagingOutputPath"])
    ).relative_to(project_root).as_posix()
    summaries_manifest = {
        "generatedAt": "2026-07-20T00:00:00+00:00",
        "originalRowCount": candidate_rows,
        "totalSummaryRows": len(summary_frame),
        "bandwidthReduction": "0.0%",
        "precomputeMode": "full",
        "incremental": {"mode": "full"},
        "lineage": {
            "candidateManifestPath": relative_manifest,
            "candidateParquetPath": relative_candidate,
        },
        "summaries": {
            "country_monthly_sales": {
                "csv": relative_csv,
                "parquet": relative_parquet,
                "rows": len(summary_frame),
                "columns": len(summary_frame.columns),
            }
        },
    }
    (summaries_root / "summaries_manifest.json").write_text(
        json.dumps(summaries_manifest, ensure_ascii=False),
        encoding="utf-8",
    )
    artifacts["summariesOutputPath"] = (
        summaries_root.relative_to(project_root).as_posix()
    )
    state["artifacts"] = artifacts
    return summaries_root


def test_run_job_marks_success_and_collects_summaries(
    tmp_path: Path, monkeypatch
) -> None:
    project_root, baseline_path, _archive_path = _configure_raw_roots(
        tmp_path,
        monkeypatch,
        active_baseline_name="JATO-2026.2-full-baseline.xlsx",
    )
    month = "2026-03"
    compare_id = "2026-02_vs_2026-03"
    job_root = project_root / "04_Processed_data" / "ops" / "jato_monthly_update_jobs"
    upload_path = job_root / "jato-update-1234abcd" / "uploads" / "patch.xlsx"
    upload_path.parent.mkdir(parents=True, exist_ok=True)
    upload_path.write_bytes(b"fake-xlsx")

    monkeypatch.setattr(
        jato_monthly_update_service, "MONTHLY_UPDATE_JOB_ROOT", job_root
    )
    prepare_script = (
        project_root
        / "03_Scripts"
        / "data_pipeline"
        / "prepare_monthly_raw_update.py"
    )
    prepare_script.parent.mkdir(parents=True, exist_ok=True)
    prepare_script.write_text("# fake", encoding="utf-8")
    monkeypatch.setattr(
        jato_monthly_update_service, "PREPARE_SCRIPT_PATH", prepare_script
    )

    state = jato_monthly_update_service._prepare_initial_job_state(
        job_id="jato-update-1234abcd",
        month=month,
        triggered_by="tester",
        upload_filename="patch.xlsx",
        stored_upload_path=upload_path,
        baseline_path=baseline_path,
        baseline_source="active",
    )
    _attach_full_batch_ingest_digest(state, month=month)
    jato_monthly_update_service._persist_job_state(state)

    def fake_run_logged_command(
        *, label: str, args: list[str], log_path: Path
    ) -> None:
        jato_monthly_update_service._append_log(
            log_path, f"{label}: {' '.join(args)}"
        )
        if label == "Prepare monthly update":
            assert "--batch-id" in args
            assert args[args.index("--batch-id") + 1] == month
            assert "--baseline" in args
            assert args[args.index("--baseline") + 1] == str(baseline_path)
            _write_plan(project_root, month, compare_id)
        elif label == "Raw compare review":
            report_path = (
                project_root
                / "04_Processed_data"
                / "reviews"
                / "raw_compare"
                / compare_id
                / "raw_compare_report.json"
            )
            report_path.parent.mkdir(parents=True, exist_ok=True)
            report_path.write_text(
                json.dumps(
                    {
                        "compareId": compare_id,
                        "decisionSuggestion": "manual_review_required",
                        "compareKeyMode": "auto",
                        "compareKeyColumns": ["国家", "MakeModel"],
                        "reviewFindings": [
                            {"severity": "blocker"},
                            {"severity": "review"},
                            {"severity": "info"},
                        ],
                        "countryFreshnessSummary": [
                            {"freshnessStatus": "advanced"},
                            {"freshnessStatus": "regressed"},
                        ],
                        "countryScopeSummary": {
                            "addedCountries": ["挪威"],
                            "removedCountries": [],
                        },
                    },
                    ensure_ascii=False,
                ),
                encoding="utf-8",
            )
        elif label == "Candidate refresh":
            candidate_root = (
                project_root
                / "04_Processed_data"
                / "staging"
                / f"{month}-mixed"
            )
            refresh_path = candidate_root / "refresh_job_report.json"
            refresh_path.parent.mkdir(parents=True, exist_ok=True)
            refresh_path.write_text(
                json.dumps(
                    {
                        "jobStatus": "success",
                        "jobElapsedSeconds": 12.8,
                        "fullManifest": {"rows": 12345, "columns": 96},
                        "partitionManifest": {"parquetFileCount": 21},
                        "incremental": {
                            "fingerprintMatched": False,
                            "fingerprintUpdated": True,
                            "regression": {
                                "changedRows": 321,
                                "changedCountryCount": 4,
                                "mergeKeyRegression": {
                                    "conflictGroupCount": 7,
                                    "conflictRowCount": 18,
                                },
                            },
                        },
                    }
                ),
                encoding="utf-8",
            )
            _write_dataset_parquet(
                candidate_root / "jato_full_archive.parquet",
                [{"国家": "瑞典", "Model": "EX30", "2026 Mar": 1}],
            )
            (candidate_root / "manifest.json").write_text(
                '{"rows": 1}',
                encoding="utf-8",
            )

    monkeypatch.setattr(
        jato_monthly_update_service,
        "_run_logged_command",
        fake_run_logged_command,
    )
    monkeypatch.setattr(
        jato_monthly_update_service,
        "_detect_partial_country_upload",
        lambda _path: None,
    )
    monkeypatch.setattr(
        jato_monthly_update_service,
        "_cache_jato_monthly_update_review",
        lambda _job_id: Path("review_bundle.json"),
    )

    jato_monthly_update_service._run_job("jato-update-1234abcd")
    payload = jato_monthly_update_service._load_job_state("jato-update-1234abcd")

    assert payload["status"] == "success"
    assert payload["phase"] == "completed"
    assert payload["error"] is None
    assert payload["plan"]["compareId"] == compare_id
    assert payload["summaries"]["rawCompare"]["blockerCount"] == 1
    assert payload["summaries"]["refresh"]["rowCount"] == 12345
    assert payload["artifacts"]["rawCompareReportPath"] == (
        f"04_Processed_data/reviews/raw_compare/{compare_id}/raw_compare_report.json"
    )


def test_run_job_injects_active_parquet_supplement_into_refresh(
    tmp_path: Path, monkeypatch
) -> None:
    project_root, baseline_path, _archive_path = _configure_raw_roots(
        tmp_path,
        monkeypatch,
        active_baseline_name="JATO-2026.2-full-baseline.xlsx",
    )
    month = "2026-03"
    compare_id = "2026-02_vs_2026-03"
    processed_root = project_root / "04_Processed_data"
    _write_dataset_parquet(
        processed_root / "jato_full_archive.parquet",
        [{"国家": "瑞典", "Model": "EX30", "2026 Jan": 10}],
    )
    job_root = processed_root / "ops" / "jato_monthly_update_jobs"
    upload_path = job_root / "jato-update-merge" / "uploads" / "patch.xlsx"
    upload_path.parent.mkdir(parents=True, exist_ok=True)
    upload_path.write_bytes(b"fake-xlsx")

    monkeypatch.setattr(
        jato_monthly_update_service, "MONTHLY_UPDATE_JOB_ROOT", job_root
    )
    prepare_script = (
        project_root
        / "03_Scripts"
        / "data_pipeline"
        / "prepare_monthly_raw_update.py"
    )
    prepare_script.parent.mkdir(parents=True, exist_ok=True)
    prepare_script.write_text("# fake", encoding="utf-8")
    monkeypatch.setattr(
        jato_monthly_update_service, "PREPARE_SCRIPT_PATH", prepare_script
    )

    state = jato_monthly_update_service._prepare_initial_job_state(
        job_id="jato-update-merge",
        month=month,
        triggered_by="tester",
        upload_filename="patch.xlsx",
        stored_upload_path=upload_path,
        baseline_path=baseline_path,
        baseline_source="active",
    )
    _attach_full_batch_ingest_digest(state, month=month)
    jato_monthly_update_service._persist_job_state(state)

    def fake_run_logged_command(
        *, label: str, args: list[str], log_path: Path
    ) -> None:
        jato_monthly_update_service._append_log(
            log_path, f"{label}: {' '.join(args)}"
        )
        if label == "Prepare monthly update":
            assert "--batch-id" in args
            assert args[args.index("--batch-id") + 1] == month
            _write_plan(project_root, month, compare_id)
        elif label == "Raw compare review":
            report_path = (
                project_root
                / "04_Processed_data"
                / "reviews"
                / "raw_compare"
                / compare_id
                / "raw_compare_report.json"
            )
            report_path.parent.mkdir(parents=True, exist_ok=True)
            report_path.write_text(
                json.dumps(
                    {
                        "compareId": compare_id,
                        "decisionSuggestion": "manual_review_required",
                        "compareKeyMode": "auto",
                        "compareKeyColumns": ["国家", "MakeModel"],
                        "reviewFindings": [],
                        "countryFreshnessSummary": [],
                        "countryScopeSummary": {
                            "addedCountries": [],
                            "removedCountries": [],
                        },
                    },
                    ensure_ascii=False,
                ),
                encoding="utf-8",
            )
        elif label == "Candidate refresh":
            assert "--supplement-missing-countries-from-parquet" in args
            assert args[args.index("--supplement-missing-countries-from-parquet") + 1] == str(
                processed_root / "jato_full_archive.parquet"
            )
            candidate_root = (
                project_root
                / "04_Processed_data"
                / "staging"
                / f"{month}-mixed"
            )
            refresh_path = candidate_root / "refresh_job_report.json"
            refresh_path.parent.mkdir(parents=True, exist_ok=True)
            refresh_path.write_text(
                json.dumps(
                    {
                        "jobStatus": "success",
                        "jobElapsedSeconds": 10.2,
                        "fullManifest": {"rows": 123, "columns": 96},
                        "partitionManifest": {"parquetFileCount": 2},
                        "incremental": {
                            "fingerprintMatched": False,
                            "fingerprintUpdated": True,
                            "regression": {
                                "changedRows": 12,
                                "changedCountryCount": 1,
                                "mergeKeyRegression": {
                                    "conflictGroupCount": 0,
                                    "conflictRowCount": 0,
                                },
                            },
                        },
                    }
                ),
                encoding="utf-8",
            )
            _write_dataset_parquet(
                candidate_root / "jato_full_archive.parquet",
                [{"国家": "瑞典", "Model": "EX30", "2026 Mar": 1}],
            )
            (candidate_root / "manifest.json").write_text(
                '{"rows": 1}',
                encoding="utf-8",
            )

    monkeypatch.setattr(
        jato_monthly_update_service,
        "_run_logged_command",
        fake_run_logged_command,
    )
    monkeypatch.setattr(
        jato_monthly_update_service,
        "_detect_partial_country_upload",
        lambda _path: None,
    )

    jato_monthly_update_service._run_job("jato-update-merge")
    payload = jato_monthly_update_service._load_job_state("jato-update-merge")

    assert payload["artifacts"]["supplementParquetPath"] == (
        "04_Processed_data/jato_full_archive.parquet"
    )


def test_run_job_marks_failed_when_stage_raises(
    tmp_path: Path, monkeypatch
) -> None:
    project_root, baseline_path, _archive_path = _configure_raw_roots(
        tmp_path,
        monkeypatch,
        active_baseline_name="JATO-2026.2-full-baseline.xlsx",
    )
    month = "2026-03"
    compare_id = "2026-02_vs_2026-03"
    job_root = project_root / "04_Processed_data" / "ops" / "jato_monthly_update_jobs"
    upload_path = job_root / "jato-update-failed" / "uploads" / "patch.xlsx"
    upload_path.parent.mkdir(parents=True, exist_ok=True)
    upload_path.write_bytes(b"fake-xlsx")

    monkeypatch.setattr(
        jato_monthly_update_service, "MONTHLY_UPDATE_JOB_ROOT", job_root
    )
    prepare_script = (
        project_root
        / "03_Scripts"
        / "data_pipeline"
        / "prepare_monthly_raw_update.py"
    )
    prepare_script.parent.mkdir(parents=True, exist_ok=True)
    prepare_script.write_text("# fake", encoding="utf-8")
    monkeypatch.setattr(
        jato_monthly_update_service, "PREPARE_SCRIPT_PATH", prepare_script
    )

    state = jato_monthly_update_service._prepare_initial_job_state(
        job_id="jato-update-failed",
        month=month,
        triggered_by="tester",
        upload_filename="patch.xlsx",
        stored_upload_path=upload_path,
        baseline_path=baseline_path,
        baseline_source="active",
    )
    _attach_full_batch_ingest_digest(state, month=month)
    jato_monthly_update_service._persist_job_state(state)

    def fake_run_logged_command(
        *, label: str, args: list[str], log_path: Path
    ) -> None:
        jato_monthly_update_service._append_log(
            log_path, f"{label}: {' '.join(args)}"
        )
        if label == "Prepare monthly update":
            assert "--batch-id" in args
            assert args[args.index("--batch-id") + 1] == month
            assert "--baseline" in args
            assert args[args.index("--baseline") + 1] == str(baseline_path)
            _write_plan(project_root, month, compare_id)
            return
        if label == "Raw compare review":
            raise RuntimeError("compare step exploded")

    monkeypatch.setattr(
        jato_monthly_update_service,
        "_run_logged_command",
        fake_run_logged_command,
    )
    monkeypatch.setattr(
        jato_monthly_update_service,
        "_detect_partial_country_upload",
        lambda _path: None,
    )

    jato_monthly_update_service._run_job("jato-update-failed")
    payload = jato_monthly_update_service._load_job_state("jato-update-failed")

    assert payload["status"] == "failed"
    assert payload["phase"] == "failed"
    assert payload["error"] == "compare step exploded"
    assert "compare step exploded" in (
        (job_root / "jato-update-failed" / "job.log").read_text(encoding="utf-8")
    )


def test_run_cleanup_archives_old_raw_data_and_removes_job_upload_copies(
    tmp_path: Path, monkeypatch
) -> None:
    project_root = tmp_path / "project"
    raw_root = project_root / "01_RAW_DATA"
    baseline_root = raw_root / "baseline"
    patch_root = raw_root / "patches"
    history_root = raw_root / "historyDataArchive"
    job_root = project_root / "04_Processed_data" / "ops" / "jato_monthly_update_jobs"

    baseline_root.mkdir(parents=True, exist_ok=True)
    patch_root.mkdir(parents=True, exist_ok=True)
    history_root.mkdir(parents=True, exist_ok=True)

    old_baseline = baseline_root / "JATO-2026.1-full-baseline.xlsx"
    new_baseline = baseline_root / "JATO-2026.3-full-baseline.xlsx"
    old_baseline.write_bytes(b"old")
    new_baseline.write_bytes(b"new")

    old_patch_dir = patch_root / "2026-02"
    new_patch_dir = patch_root / "2026-03"
    old_patch_dir.mkdir()
    new_patch_dir.mkdir()
    (old_patch_dir / "old.xlsx").write_bytes(b"old-patch")
    (new_patch_dir / "new.xlsx").write_bytes(b"new-patch")

    monkeypatch.setattr(jato_monthly_update_service, "PROJECT_ROOT", project_root)
    monkeypatch.setattr(jato_monthly_update_service, "RAW_DATA_ROOT", raw_root)
    monkeypatch.setattr(jato_monthly_update_service, "BASELINE_ROOT", baseline_root)
    monkeypatch.setattr(jato_monthly_update_service, "PATCHES_ROOT", patch_root)
    monkeypatch.setattr(
        jato_monthly_update_service, "HISTORY_ARCHIVE_ROOT", history_root
    )
    monkeypatch.setattr(
        jato_monthly_update_service, "MONTHLY_UPDATE_JOB_ROOT", job_root
    )

    success_upload = job_root / "job-success" / "uploads" / "patch.xlsx"
    success_upload.parent.mkdir(parents=True, exist_ok=True)
    success_upload.write_bytes(b"upload")
    success_state = jato_monthly_update_service._prepare_initial_job_state(
        job_id="job-success",
        month="2026-03",
        triggered_by="tester",
        upload_filename="patch.xlsx",
        stored_upload_path=success_upload,
    )
    success_state["status"] = "success"
    success_state["phase"] = "completed"
    jato_monthly_update_service._persist_job_state(success_state)

    failed_upload = job_root / "job-failed" / "uploads" / "patch.xlsx"
    failed_upload.parent.mkdir(parents=True, exist_ok=True)
    failed_upload.write_bytes(b"failed-upload")
    failed_state = jato_monthly_update_service._prepare_initial_job_state(
        job_id="job-failed",
        month="2026-03",
        triggered_by="tester",
        upload_filename="patch.xlsx",
        stored_upload_path=failed_upload,
    )
    failed_state["status"] = "failed"
    failed_state["phase"] = "failed"
    failed_state["error"] = "prepare exploded"
    jato_monthly_update_service._persist_job_state(failed_state)

    result = jato_monthly_update_service.run_jato_monthly_update_cleanup(
        triggered_by="tester"
    )

    assert result["triggeredBy"] == "tester"
    assert result["cleanupTier"] == "safe"
    assert result["freedBytes"] > 0
    assert (
        result["activeBaselinePath"]
        == "01_RAW_DATA/baseline/JATO-2026.3-full-baseline.xlsx"
    )
    assert result["activePatchMonth"] == "2026-03"
    assert result["archivedBaselineCount"] == 1
    assert result["archivedBaselines"] == [
        "01_RAW_DATA/historyDataArchive/baseline/JATO-2026.1-full-baseline.xlsx"
    ]
    assert result["archivedPatchDirCount"] == 1
    assert result["archivedPatchDirs"] == [
        "01_RAW_DATA/historyDataArchive/patches/2026-02"
    ]
    assert result["removedUploadSessionDirCount"] == 0
    assert result["removedUploadSessionDirs"] == []
    assert result["removedJobUploadDirCount"] == 2
    assert sorted(result["removedJobUploadDirs"]) == sorted(
        [
            "04_Processed_data/ops/jato_monthly_update_jobs/job-success/uploads",
            "04_Processed_data/ops/jato_monthly_update_jobs/job-failed/uploads",
        ]
    )
    assert result["deletedReviewDirCount"] == 0
    assert result["deletedStagingDirCount"] == 0
    assert result["deletedRefreshBackupDirCount"] == 0
    assert result["deletedArchivedBaselineCount"] == 0
    assert result["deletedArchivedPatchDirCount"] == 0
    assert not old_baseline.exists()
    assert new_baseline.exists()
    assert not old_patch_dir.exists()
    assert new_patch_dir.exists()
    assert (history_root / "baseline" / old_baseline.name).exists()
    assert (history_root / "patches" / old_patch_dir.name).exists()
    assert not success_upload.parent.exists()
    assert not failed_upload.parent.exists()

    payload = jato_monthly_update_service._load_job_state("job-success")
    assert payload["upload"]["storedPath"] is None
    failed_payload = jato_monthly_update_service._load_job_state("job-failed")
    assert failed_payload["upload"]["storedPath"] is None


def test_cautious_cleanup_removes_regenerable_artifacts_and_archives(
    tmp_path: Path, monkeypatch
) -> None:
    project_root = tmp_path / "project"
    raw_root = project_root / "01_RAW_DATA"
    baseline_root = raw_root / "baseline"
    patch_root = raw_root / "patches"
    history_root = raw_root / "historyDataArchive"
    job_root = project_root / "04_Processed_data" / "ops" / "jato_monthly_update_jobs"
    processed_root = project_root / "04_Processed_data"

    baseline_root.mkdir(parents=True, exist_ok=True)
    patch_root.mkdir(parents=True, exist_ok=True)
    (history_root / "baseline").mkdir(parents=True, exist_ok=True)
    (history_root / "patches").mkdir(parents=True, exist_ok=True)

    (baseline_root / "JATO-2026.3-full-baseline.xlsx").write_bytes(b"new")
    (patch_root / "2026-03").mkdir()
    ((patch_root / "2026-03") / "new.xlsx").write_bytes(b"new-patch")
    (history_root / "baseline" / "old-archive.xlsx").write_bytes(b"archived-baseline")
    (history_root / "patches" / "2026-01").mkdir()
    ((history_root / "patches" / "2026-01") / "patch.xlsx").write_bytes(b"archived-patch")

    review_dir = processed_root / "reviews" / "raw_compare" / "2026-01_vs_2026-03"
    review_dir.mkdir(parents=True, exist_ok=True)
    (review_dir / "raw_compare_report.json").write_text("{}", encoding="utf-8")

    staging_dir = processed_root / "staging" / "2026-03-r1-mixed"
    staging_dir.mkdir(parents=True, exist_ok=True)
    (staging_dir / "manifest.json").write_text("{}", encoding="utf-8")

    backup_dir = processed_root / ".refresh_backups" / "manual-promote-1"
    backup_dir.mkdir(parents=True, exist_ok=True)
    (backup_dir / "manifest.json").write_text("{}", encoding="utf-8")

    upload_session_dir = job_root / "_upload_sessions" / "session-1"
    upload_session_dir.mkdir(parents=True, exist_ok=True)
    (upload_session_dir / "upload_state.json").write_text(
        '{"uploadId":"session-1","status":"consumed"}',
        encoding="utf-8",
    )

    monkeypatch.setattr(jato_monthly_update_service, "PROJECT_ROOT", project_root)
    monkeypatch.setattr(jato_monthly_update_service, "RAW_DATA_ROOT", raw_root)
    monkeypatch.setattr(jato_monthly_update_service, "BASELINE_ROOT", baseline_root)
    monkeypatch.setattr(jato_monthly_update_service, "PATCHES_ROOT", patch_root)
    monkeypatch.setattr(jato_monthly_update_service, "HISTORY_ARCHIVE_ROOT", history_root)
    monkeypatch.setattr(jato_monthly_update_service, "MONTHLY_UPDATE_JOB_ROOT", job_root)

    result = jato_monthly_update_service.run_jato_monthly_update_cleanup(
        triggered_by="tester",
        cleanup_tier="cautious",
    )

    assert result["cleanupTier"] == "cautious"
    assert result["removedUploadSessionDirCount"] == 1
    assert result["deletedReviewDirCount"] == 1
    assert result["deletedStagingDirCount"] == 1
    assert result["deletedRefreshBackupDirCount"] == 1
    assert result["deletedArchivedBaselineCount"] == 1
    assert result["deletedArchivedPatchDirCount"] == 1
    assert result["freedBytes"] > 0
    assert not review_dir.exists()
    assert not staging_dir.exists()
    assert not backup_dir.exists()
    assert not upload_session_dir.exists()
    assert not (history_root / "baseline" / "old-archive.xlsx").exists()
    assert not (history_root / "patches" / "2026-01").exists()


def test_cleanup_refuses_active_digest_and_preserves_session(
    tmp_path: Path, monkeypatch
) -> None:
    project_root, _baseline_path, _archive_path = _configure_raw_roots(
        tmp_path,
        monkeypatch,
        active_baseline_name="JATO-2026.3-full-baseline.xlsx",
    )
    job_root = (
        project_root
        / "04_Processed_data"
        / "ops"
        / "jato_monthly_update_jobs"
    )
    monkeypatch.setattr(
        jato_monthly_update_service,
        "MONTHLY_UPDATE_JOB_ROOT",
        job_root,
    )
    session_dir = job_root / "_upload_sessions" / "digesting-upload"
    session_dir.mkdir(parents=True, exist_ok=True)
    (session_dir / "upload_state.json").write_text(
        '{"uploadId":"digesting-upload","status":"digesting"}',
        encoding="utf-8",
    )

    with pytest.raises(HTTPException) as exc_info:
        jato_monthly_update_service.run_jato_monthly_update_cleanup(
            triggered_by="tester",
        )

    assert exc_info.value.status_code == 409
    assert "digesting-upload" in str(exc_info.value.detail)
    assert session_dir.exists()


def test_promote_current_active_to_baseline_exports_snapshot_and_archives_old(
    tmp_path: Path, monkeypatch
) -> None:
    project_root, _baseline_path, _archive_path = _configure_raw_roots(
        tmp_path,
        monkeypatch,
        active_baseline_name="JATO-2026.2-full-21countries-baseline.xlsx",
    )
    processed_root = project_root / "04_Processed_data"
    processed_root.mkdir(parents=True, exist_ok=True)
    active_parquet = processed_root / "jato_full_archive.parquet"
    pd.DataFrame(
        {
            "国家": ["德国", "波兰"],
            "Make": ["BMW", "Tesla"],
            "2026 Jan": [10, 12],
            "2026 Feb": [11, None],
            "2026 Mar": [None, 14],
        }
    ).to_parquet(active_parquet, index=False)

    job_root = processed_root / "ops" / "jato_monthly_update_jobs"
    monkeypatch.setattr(
        jato_monthly_update_service, "MONTHLY_UPDATE_JOB_ROOT", job_root
    )
    monkeypatch.setattr(
        jato_monthly_update_service,
        "_launch_job_thread",
        lambda _job_id: None,
    )

    result = jato_monthly_update_service.promote_current_active_to_baseline(
        triggered_by="tester"
    )

    assert result["status"] == "queued"
    assert result["requestedBy"] == "tester"
    operation_id = result["operationId"]
    assert (
        jato_monthly_update_service._run_baseline_promotion_operation()
        == operation_id
    )
    result = (
        jato_monthly_update_service._serialize_baseline_promotion_state(
            jato_monthly_update_service._load_baseline_promotion_state()
        )
        or {}
    )
    assert result["status"] == "success"
    assert result["triggeredBy"] == "tester"
    assert result["detectedLatestMonth"] == "2026-03"
    assert result["countryCount"] == 2
    assert result["rowCount"] == 2
    assert result["archivedBaselineCount"] == 1
    assert result["archivedBaselines"] == [
        "01_RAW_DATA/historyDataArchive/baseline/JATO-2026.2-full-21countries-baseline.xlsx"
    ]

    promoted_path = project_root / str(result["baselinePath"])
    assert promoted_path.exists()
    exported = pd.read_excel(promoted_path, sheet_name="Data Export")
    assert exported.shape == (2, 5)
    assert list(exported.columns) == ["国家", "Make", "2026 Jan", "2026 Feb", "2026 Mar"]
    assert (
        project_root
        / "01_RAW_DATA"
        / "historyDataArchive"
        / "baseline"
        / "JATO-2026.2-full-21countries-baseline.xlsx"
    ).exists()


def test_promote_baseline_refuses_ready_upload_session(
    tmp_path: Path, monkeypatch
) -> None:
    project_root, _baseline_path, _archive_path = _configure_raw_roots(
        tmp_path,
        monkeypatch,
        active_baseline_name="JATO-2026.3-full-baseline.xlsx",
    )
    job_root = (
        project_root
        / "04_Processed_data"
        / "ops"
        / "jato_monthly_update_jobs"
    )
    monkeypatch.setattr(
        jato_monthly_update_service,
        "MONTHLY_UPDATE_JOB_ROOT",
        job_root,
    )
    session_dir = job_root / "_upload_sessions" / "ready-upload"
    session_dir.mkdir(parents=True, exist_ok=True)
    (session_dir / "upload_state.json").write_text(
        json.dumps(
            {
                "uploadId": "ready-upload",
                "status": "ready",
                "updatedAt": (
                    jato_monthly_update_service._utc_now().isoformat()
                ),
            }
        ),
        encoding="utf-8",
    )

    with pytest.raises(HTTPException) as exc_info:
        jato_monthly_update_service.promote_current_active_to_baseline(
            triggered_by="tester",
        )

    assert exc_info.value.status_code == 409
    assert "ready-upload" in str(exc_info.value.detail)


def test_get_monthly_update_maintenance_status_summarizes_storage(
    tmp_path: Path, monkeypatch
) -> None:
    project_root, _baseline_path, _archive_path = _configure_raw_roots(
        tmp_path,
        monkeypatch,
        active_baseline_name="JATO-2026.3-full-21countries-baseline.xlsx",
        archived_baseline_name="JATO-2026.2-full-21countries-baseline.xlsx",
    )
    processed_root = project_root / "04_Processed_data"
    patch_dir = project_root / "01_RAW_DATA" / "patches" / "2026-03-r1"
    patch_dir.mkdir(parents=True, exist_ok=True)
    (patch_dir / "patch.xlsx").write_bytes(b"patch")

    active_parquet = processed_root / "jato_full_archive.parquet"
    active_parquet.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame({"国家": ["德国"], "2026 Mar": [1]}).to_parquet(active_parquet, index=False)
    (processed_root / "manifest.json").write_text("{}", encoding="utf-8")
    (processed_root / "dataset_fingerprint.json").write_text("{}", encoding="utf-8")
    (processed_root / "refresh_job_report.json").write_text("{}", encoding="utf-8")
    (processed_root / "partitioned_dataset_v1" / "国家=德国").mkdir(parents=True, exist_ok=True)
    ((processed_root / "partitioned_dataset_v1" / "国家=德国") / "part-0.parquet").write_bytes(b"x")
    ((processed_root / "reviews" / "raw_compare" / "2026-03-r1") / "raw_compare_report.json").parent.mkdir(parents=True, exist_ok=True)
    ((processed_root / "reviews" / "raw_compare" / "2026-03-r1") / "raw_compare_report.json").write_text("{}", encoding="utf-8")
    ((processed_root / "staging" / "2026-03-r1-mixed") / "refresh_job_report.json").parent.mkdir(parents=True, exist_ok=True)
    ((processed_root / "staging" / "2026-03-r1-mixed") / "refresh_job_report.json").write_text("{}", encoding="utf-8")
    ((processed_root / ".refresh_backups" / "backup-a") / "manifest.json").parent.mkdir(parents=True, exist_ok=True)
    ((processed_root / ".refresh_backups" / "backup-a") / "manifest.json").write_text("{}", encoding="utf-8")

    job_root = processed_root / "ops" / "jato_monthly_update_jobs"
    monkeypatch.setattr(
        jato_monthly_update_service, "MONTHLY_UPDATE_JOB_ROOT", job_root
    )
    upload_dir = job_root / "job-a" / "uploads"
    upload_dir.mkdir(parents=True, exist_ok=True)
    (upload_dir / "patch.xlsx").write_bytes(b"upload")
    upload_session_chunks = job_root / "_upload_sessions" / "upload-a" / "chunks"
    upload_session_chunks.mkdir(parents=True, exist_ok=True)
    (upload_session_chunks / "00001.part").write_bytes(b"chunk")

    status = jato_monthly_update_service.get_jato_monthly_update_maintenance_status()

    assert status["activeBaselinePath"] == "01_RAW_DATA/baseline/JATO-2026.3-full-21countries-baseline.xlsx"
    assert status["activeBaselineSource"] == "active"
    assert status["latestPatchBatch"] == "2026-03-r1"
    assert status["trackedStorageBytes"] > 0
    metrics = {item["key"]: item for item in status["storageMetrics"]}
    assert metrics["upload-session-cache"]["bytes"] > 0
    assert metrics["job-upload-copies"]["bytes"] > 0
    assert metrics["active-dataset"]["bytes"] > 0
    assert metrics["patch-batches"]["bytes"] > 0


def test_maintenance_status_marks_orphaned_baseline_promotion_failed(
    tmp_path: Path, monkeypatch
) -> None:
    project_root, _baseline_path, _archive_path = _configure_raw_roots(
        tmp_path,
        monkeypatch,
        active_baseline_name="JATO-2026.3-full-21countries-baseline.xlsx",
    )
    job_root = (
        project_root
        / "04_Processed_data"
        / "ops"
        / "jato_monthly_update_jobs"
    )
    monkeypatch.setattr(
        jato_monthly_update_service,
        "MONTHLY_UPDATE_JOB_ROOT",
        job_root,
    )
    monkeypatch.setattr(
        jato_monthly_update_service,
        "_process_exists",
        lambda _pid: False,
    )
    jato_monthly_update_service._write_json(
        jato_monthly_update_service._baseline_promotion_state_path(),
        {
            "operationId": "jato-baseline-orphaned",
            "status": "running",
            "workerPid": 424242,
        },
    )

    status = (
        jato_monthly_update_service
        .get_jato_monthly_update_maintenance_status()
    )

    promotion = status["baselinePromotion"]
    assert promotion["status"] == "failed"
    assert promotion["failureDigest"]["code"] == "WORKER_LOST"
    assert promotion["finishedAt"]


def test_chunked_upload_session_can_be_completed_and_queued(
    tmp_path: Path, monkeypatch
) -> None:
    _project_root, _baseline_path, _archive_path = _configure_raw_roots(
        tmp_path,
        monkeypatch,
        archived_baseline_name="JATO-2026.1-full-baseline.xlsx",
    )
    job_root = tmp_path / "jobs"
    monkeypatch.setattr(
        jato_monthly_update_service, "MONTHLY_UPDATE_JOB_ROOT", job_root
    )
    monkeypatch.setattr(jato_monthly_update_service, "UPLOAD_CHUNK_SIZE_BYTES", 4)
    monkeypatch.setattr(
        jato_monthly_update_service, "_launch_job_thread", lambda job_id: None
    )
    monkeypatch.setattr(
        jato_monthly_update_service,
        "_launch_upload_digest_process",
        lambda _upload_id: 4242,
    )
    monkeypatch.setattr(
        jato_monthly_update_service,
        "_build_upload_ingest_digest",
        lambda *, path, file_sha256, size_bytes: _ready_full_batch_ingest_digest(
            month="2026-03",
            file_sha256=file_sha256,
            size_bytes=size_bytes,
        ),
    )
    monkeypatch.setattr(
        jato_monthly_update_service,
        "_allocate_batch_id",
        lambda month: f"{month}-r1",
    )
    monkeypatch.setattr(
        jato_monthly_update_service,
        "_active_dataset_version",
        lambda: "active-test-version",
    )

    initiated = jato_monthly_update_service.initiate_jato_monthly_update_upload(
        filename="JATO-2026.03-patch.xlsx",
        size_bytes=10,
        resume_key="resume-key-1",
        triggered_by="tester",
    )

    assert initiated["totalChunks"] == 3
    upload_id = initiated["uploadId"]
    resumed = jato_monthly_update_service.initiate_jato_monthly_update_upload(
        filename="JATO-2026.03-patch.xlsx",
        size_bytes=10,
        resume_key="resume-key-1",
        triggered_by="tester",
    )
    assert resumed["uploadId"] == upload_id

    status = jato_monthly_update_service.upload_jato_monthly_update_chunk(
        upload_id=upload_id,
        part_number=1,
        content=b"abcd",
        chunk_sha256=hashlib.sha256(b"abcd").hexdigest(),
        requested_by="tester",
        requested_role="editor",
    )
    assert status["receivedChunks"] == [1]
    status = jato_monthly_update_service.get_jato_monthly_update_upload(
        upload_id,
        requested_by="tester",
        requested_role="editor",
    )
    assert status["uploadedBytes"] == 4
    jato_monthly_update_service.upload_jato_monthly_update_chunk(
        upload_id=upload_id,
        part_number=2,
        content=b"efgh",
        chunk_sha256=hashlib.sha256(b"efgh").hexdigest(),
        requested_by="tester",
        requested_role="editor",
    )
    completed = jato_monthly_update_service.upload_jato_monthly_update_chunk(
        upload_id=upload_id,
        part_number=3,
        content=b"ij",
        chunk_sha256=hashlib.sha256(b"ij").hexdigest(),
        requested_by="tester",
        requested_role="editor",
    )
    assert completed["receivedChunkCount"] == 3

    assembled = jato_monthly_update_service.complete_jato_monthly_update_upload(
        upload_id=upload_id,
        requested_by="tester",
        requested_role="editor",
    )
    assert assembled["status"] == "assembling"
    monkeypatch.setenv(
        "APP_JATO_DIGEST_ATTEMPT_ID",
        jato_monthly_update_service._load_upload_session(upload_id)[
            "digestAttempt"
        ]["attemptId"],
    )

    digested = jato_monthly_update_service.run_jato_monthly_update_upload_digest(
        upload_id
    )
    assert digested["status"] == "ready"
    assert digested["uploadedBytes"] == 10
    assert digested["fileSha256"] == hashlib.sha256(b"abcdefghij").hexdigest()
    assert digested["ingestDigest"]["route"] == "full_batch"

    job = jato_monthly_update_service.create_jato_monthly_update_job_from_upload(
        upload_id=upload_id,
        triggered_by="tester",
    )

    assert job["status"] == "queued"
    assert job["month"] == "2026-03"  # parsed from filename "JATO-2026.03-patch.xlsx"
    assert job["batchId"] == "2026-03-r1"  # from _allocate_batch_id mock
    assert job["phase"] == "queued"
    assert job["upload"]["sizeBytes"] == 10
    assert job["upload"]["sha256"] == hashlib.sha256(b"abcdefghij").hexdigest()
    assert job["upload"]["originalFilename"] == "JATO-2026.03-patch.xlsx"
    stored_path = jato_monthly_update_service._project_path(
        job["upload"]["storedPath"]
    )
    assert stored_path is not None
    assert stored_path.parent == job_root / job["jobId"] / "uploads"
    assert stored_path.read_bytes() == b"abcdefghij"
    upload_state = jato_monthly_update_service.get_jato_monthly_update_upload(
        upload_id,
        requested_by="tester",
        requested_role="editor",
    )
    assert upload_state["status"] == "consumed"
    assert upload_state["consumedJobId"] == job["jobId"]


def test_retry_failed_job_reuses_stored_upload_copy(
    tmp_path: Path, monkeypatch
) -> None:
    project_root, baseline_path, _archive_path = _configure_raw_roots(
        tmp_path,
        monkeypatch,
        active_baseline_name="JATO-2026.2-full-baseline.xlsx",
    )
    job_root = project_root / "04_Processed_data" / "ops" / "jato_monthly_update_jobs"
    monkeypatch.setattr(
        jato_monthly_update_service, "MONTHLY_UPDATE_JOB_ROOT", job_root
    )
    monkeypatch.setattr(
        jato_monthly_update_service, "_launch_job_thread", lambda job_id: None
    )
    monkeypatch.setattr(
        jato_monthly_update_service,
        "_detect_latest_month_from_upload",
        lambda _path: "2026-03",
    )
    monkeypatch.setattr(
        jato_monthly_update_service,
        "_allocate_batch_id",
        lambda month: f"{month}-r2",
    )

    source_upload = job_root / "jato-update-failed" / "uploads" / "patch.xlsx"
    source_upload.parent.mkdir(parents=True, exist_ok=True)
    source_upload.write_bytes(b"retry-me")
    failed_state = jato_monthly_update_service._prepare_initial_job_state(
        job_id="jato-update-failed",
        month="2026-03",
        triggered_by="tester",
        upload_filename="patch.xlsx",
        stored_upload_path=source_upload,
        file_sha256=hashlib.sha256(b"retry-me").hexdigest(),
        baseline_path=baseline_path,
        baseline_source="active",
    )
    failed_state["status"] = "failed"
    failed_state["phase"] = "failed"
    failed_state["error"] = "prepare exploded"
    jato_monthly_update_service._persist_job_state(failed_state)

    retried = jato_monthly_update_service.retry_failed_jato_monthly_update_job(
        source_job_id="jato-update-failed",
        triggered_by="retry-user",
    )

    assert retried["jobId"] != "jato-update-failed"
    assert retried["status"] == "queued"
    assert retried["month"] == "2026-03"  # from source job state
    assert retried["batchId"] == "2026-03-r2"  # from _allocate_batch_id mock
    assert retried["phase"] == "queued"
    assert retried["triggeredBy"] == "retry-user"
    assert retried["upload"]["originalFilename"] == "patch.xlsx"
    assert retried["upload"]["sha256"] == hashlib.sha256(b"retry-me").hexdigest()
    assert retried["artifacts"]["retriedFromJobId"] == "jato-update-failed"

    retried_upload = jato_monthly_update_service._project_path(
        retried["upload"]["storedPath"]
    )
    assert retried_upload is not None
    assert retried_upload.parent == job_root / retried["jobId"] / "uploads"
    assert retried_upload.exists()
    assert retried_upload.read_bytes() == b"retry-me"
    assert source_upload.read_bytes() == b"retry-me"


def test_create_job_from_upload_restores_assembled_file_when_queue_fails(
    tmp_path: Path, monkeypatch
) -> None:
    job_root = tmp_path / "jobs"
    monkeypatch.setattr(
        jato_monthly_update_service, "MONTHLY_UPDATE_JOB_ROOT", job_root
    )
    monkeypatch.setattr(jato_monthly_update_service, "UPLOAD_CHUNK_SIZE_BYTES", 4)
    monkeypatch.setattr(
        jato_monthly_update_service,
        "_launch_upload_digest_process",
        lambda _upload_id: 4242,
    )
    monkeypatch.setattr(
        jato_monthly_update_service,
        "_build_upload_ingest_digest",
        lambda *, path, file_sha256, size_bytes: _ready_full_batch_ingest_digest(
            month="2026-03",
            file_sha256=file_sha256,
            size_bytes=size_bytes,
        ),
    )
    monkeypatch.setattr(
        jato_monthly_update_service,
        "_active_dataset_version",
        lambda: "active-test-version",
    )

    initiated = jato_monthly_update_service.initiate_jato_monthly_update_upload(
        filename="JATO-2026.03-patch.xlsx",
        size_bytes=10,
        resume_key="resume-key-fail",
        triggered_by="tester",
    )
    upload_id = initiated["uploadId"]
    jato_monthly_update_service.upload_jato_monthly_update_chunk(
        upload_id=upload_id,
        part_number=1,
        content=b"abcd",
        chunk_sha256=hashlib.sha256(b"abcd").hexdigest(),
        requested_by="tester",
        requested_role="editor",
    )
    jato_monthly_update_service.upload_jato_monthly_update_chunk(
        upload_id=upload_id,
        part_number=2,
        content=b"efgh",
        chunk_sha256=hashlib.sha256(b"efgh").hexdigest(),
        requested_by="tester",
        requested_role="editor",
    )
    jato_monthly_update_service.upload_jato_monthly_update_chunk(
        upload_id=upload_id,
        part_number=3,
        content=b"ij",
        chunk_sha256=hashlib.sha256(b"ij").hexdigest(),
        requested_by="tester",
        requested_role="editor",
    )
    assembled = jato_monthly_update_service.complete_jato_monthly_update_upload(
        upload_id=upload_id,
        requested_by="tester",
        requested_role="editor",
    )
    assert assembled["status"] == "assembling"
    monkeypatch.setenv(
        "APP_JATO_DIGEST_ATTEMPT_ID",
        jato_monthly_update_service._load_upload_session(upload_id)[
            "digestAttempt"
        ]["attemptId"],
    )
    digested = jato_monthly_update_service.run_jato_monthly_update_upload_digest(
        upload_id
    )
    assert digested["status"] == "ready"
    assembled_path = jato_monthly_update_service._upload_session_assembled_path(
        upload_id,
        "JATO-2026.03-patch.xlsx",
    )

    def _raise_queue_failure(**kwargs):
        raise RuntimeError("queue failed")

    monkeypatch.setattr(
        jato_monthly_update_service,
        "_queue_monthly_update_job_from_stored_upload",
        _raise_queue_failure,
    )

    try:
        jato_monthly_update_service.create_jato_monthly_update_job_from_upload(
            upload_id=upload_id,
            triggered_by="tester",
        )
    except RuntimeError as exc:
        assert str(exc) == "queue failed"
    else:
        raise AssertionError("Expected queue failure")

    assert assembled_path.exists()
    assert assembled_path.read_bytes() == b"abcdefghij"
    assert not any(path.name.startswith("jato-update-") for path in job_root.iterdir() if path.is_dir())
    upload_state = jato_monthly_update_service.get_jato_monthly_update_upload(
        upload_id,
        requested_by="tester",
        requested_role="editor",
    )
    assert upload_state["status"] == "ready"


def test_get_review_bundle_reads_compare_outputs(tmp_path: Path, monkeypatch) -> None:
    project_root = tmp_path / "project"
    job_root = project_root / "04_Processed_data" / "ops" / "jato_monthly_update_jobs"
    monkeypatch.setattr(jato_monthly_update_service, "PROJECT_ROOT", project_root)
    monkeypatch.setattr(jato_monthly_update_service, "MONTHLY_UPDATE_JOB_ROOT", job_root)

    job_id = "jato-update-review"
    upload_path = job_root / job_id / "uploads" / "patch.xlsx"
    upload_path.parent.mkdir(parents=True, exist_ok=True)
    upload_path.write_bytes(b"fake")

    review_dir = project_root / "04_Processed_data" / "reviews" / "raw_compare" / "2026-02_vs_2026-03"
    review_dir.mkdir(parents=True, exist_ok=True)
    (review_dir / "review_checklist.md").write_text("## checklist\n- check rows\n", encoding="utf-8")
    (review_dir / "conflict_samples.json").write_text(
        json.dumps(
            {
                "sampledCountries": ["DE", "PL"],
                "samples": [
                    {
                        "country": "DE",
                        "businessKey": {"国家": "DE", "Make": "VW", "Model": "ID.4"},
                        "oldValueDigest": "old-digest",
                        "newValueDigest": "new-digest",
                        "changedFields": ["2026 Jan", "2026 Feb"],
                    },
                    {
                        "country": "PL",
                        "businessKey": {"国家": "PL", "Make": "Skoda", "Model": "Enyaq"},
                        "oldValueDigest": "old-digest-2",
                        "newValueDigest": "new-digest-2",
                        "changedFields": ["2026 Mar"],
                    },
                ],
            }
        ),
        encoding="utf-8",
    )
    (review_dir / "raw_compare_report.json").write_text(
        json.dumps(
            {
                "compareId": "2026-02_vs_2026-03",
                "decisionSuggestion": "manual_review_required",
                "compareKeyColumns": ["国家", "MakeModel"],
                "reviewFindings": [
                    {
                        "severity": "review",
                        "scope": "country",
                        "target": "DE",
                        "ruleId": "price-jump",
                        "message": "Unexpected jump",
                        "metrics": {"delta": 15},
                        "suggestedAction": "inspect",
                    }
                ],
                "overlapChangeSummary": [
                    {
                        "country": "DE",
                        "compareMonths": ["2026 Jan"],
                        "compareKeyColumns": ["国家", "MakeModel"],
                        "addedRecordCount": 1,
                        "removedRecordCount": 0,
                        "changedRecordCount": 12,
                        "unchangedRecordCount": 88,
                        "changeRate": 0.12,
                        "sampleAddedKeys": [{"国家": "DE", "MakeModel": "VW ID.4"}],
                        "sampleRemovedKeys": [],
                        "sampleChangedKeys": [{"国家": "DE", "MakeModel": "VW ID.3"}],
                    }
                ],
                "countryFreshnessSummary": [
                    {
                        "country": "DE",
                        "oldLatestMonth": "2026 Jan",
                        "newLatestMonth": "2026 Mar",
                        "freshnessStatus": "advanced",
                        "rowDelta": 12,
                    }
                ],
                "countryCoverageSummary": [
                    {
                        "country": "DE",
                        "oldMonths": ["2026 Jan"],
                        "newMonths": ["2026 Jan", "2026 Feb", "2026 Mar"],
                        "addedMonths": ["2026 Feb", "2026 Mar"],
                        "removedMonths": [],
                        "overlappingMonths": ["2026 Jan"],
                        "coverageStatus": "expanded",
                    }
                ],
                "timeAxisCheck": {"hasOverlap": True},
                "countryScopeSummary": {"addedCountries": ["DE"]},
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )
    refresh_report = project_root / "04_Processed_data" / "staging" / "2026-03-mixed" / "refresh_job_report.json"
    refresh_report.parent.mkdir(parents=True, exist_ok=True)
    refresh_report.write_text(
        json.dumps(
            {
                "jobStatus": "success",
                "jobElapsedSeconds": 22.5,
                "fullManifest": {"rows": 123, "columns": 96},
                "partitionManifest": {"parquetFileCount": 21},
                "incremental": {"fingerprintMatched": False, "fingerprintUpdated": True},
            }
        ),
        encoding="utf-8",
    )
    candidate_parquet = (
        project_root
        / "04_Processed_data"
        / "staging"
        / "2026-03-mixed"
        / "jato_full_archive.parquet"
    )
    _write_dataset_parquet(
        candidate_parquet,
        [
            {"国家": "DE", "2026 Jan": 182526, "2026 Feb": 195317, "2026 Mar": 275452},
            {"国家": "PL", "2026 Jan": 12345},
        ],
    )
    active_parquet = project_root / "04_Processed_data" / "jato_full_archive.parquet"
    _write_dataset_parquet(
        active_parquet,
        [
            {"国家": "DE", "2026 Jan": 182526, "2026 Feb": 190000, "2026 Mar": None},
            {"国家": "PL", "2026 Jan": 12345},
        ],
    )

    state = jato_monthly_update_service._prepare_initial_job_state(
        job_id=job_id,
        month="2026-03",
        triggered_by="tester",
        upload_filename="patch.xlsx",
        stored_upload_path=upload_path,
    )
    state["artifacts"] = {
        "reviewDir": "04_Processed_data/reviews/raw_compare/2026-02_vs_2026-03",
        "rawCompareReportPath": "04_Processed_data/reviews/raw_compare/2026-02_vs_2026-03/raw_compare_report.json",
        "refreshReportPath": "04_Processed_data/staging/2026-03-mixed/refresh_job_report.json",
        "stagingOutputPath": "04_Processed_data/staging/2026-03-mixed/jato_full_archive.parquet",
        "manifestPath": "04_Processed_data/staging/2026-03-mixed/manifest.json",
        "partitionOutputPath": "04_Processed_data/staging/2026-03-mixed/partitioned_dataset_v1",
        "fingerprintPath": "04_Processed_data/staging/2026-03-mixed/dataset_fingerprint.json",
        "summariesOutputPath": "04_Processed_data/staging/2026-03-mixed/summaries",
    }
    (candidate_parquet.parent / "manifest.json").write_text(
        "{}",
        encoding="utf-8",
    )
    partition_path = candidate_parquet.parent / "partitioned_dataset_v1"
    partition_path.mkdir(parents=True, exist_ok=True)
    (partition_path / "marker").write_text("partition", encoding="utf-8")
    (candidate_parquet.parent / "dataset_fingerprint.json").write_text(
        "{}",
        encoding="utf-8",
    )
    summaries_path = candidate_parquet.parent / "summaries"
    summaries_path.mkdir(parents=True, exist_ok=True)
    (summaries_path / "marker").write_text("summaries", encoding="utf-8")
    jato_monthly_update_service._persist_job_state(state)

    review = jato_monthly_update_service.get_jato_monthly_update_review(
        job_id,
        allow_build=True,
    )

    assert review["jobId"] == job_id
    assert review["compareId"] == "2026-02_vs_2026-03"
    assert review["decisionSuggestion"] == "manual_review_required"
    assert review["compareKeyColumns"] == ["国家", "MakeModel"]
    assert review["checklistMarkdown"] == "## checklist\n- check rows\n"
    assert review["sampledCountries"] == ["DE", "PL"]
    assert review["conflictSampleCount"] == 2
    assert review["conflictSamples"][0]["country"] == "DE"
    assert review["conflictSamples"][0]["businessKey"]["Model"] == "ID.4"
    assert review["conflictSamples"][0]["changedFields"] == ["2026 Jan", "2026 Feb"]
    assert review["overlapChangeSummary"][0]["country"] == "DE"
    assert review["overlapChangeSummary"][0]["sampleChangedKeys"][0]["MakeModel"] == "VW ID.3"
    assert review["countryFreshnessSummary"][0]["newLatestMonth"] == "2026 Mar"
    assert review["countryCoverageSummary"][0]["addedMonths"] == ["2026 Feb", "2026 Mar"]
    assert review["reviewFindings"][0]["ruleId"] == "price-jump"
    assert review["refreshSummary"]["jobStatus"] == "success"
    assert review["refreshSummary"]["rowCount"] == 123
    assert review["countrySalesReferenceLabel"] == "网站当前 active"
    assert review["countryMonthlySalesError"] is None
    assert review["countryMonthlySalesSummary"][0]["country"] == "DE"
    assert review["countryMonthlySalesSummary"][0]["rows"] == [
        {
            "month": "2026 Jan",
            "referenceSales": 182526,
            "candidateSales": 182526,
            "deltaSales": 0,
            "changeStatus": "unchanged",
        },
        {
            "month": "2026 Feb",
            "referenceSales": 190000,
            "candidateSales": 195317,
            "deltaSales": 5317,
            "changeStatus": "changed",
        },
        {
            "month": "2026 Mar",
            "referenceSales": None,
            "candidateSales": 275452,
            "deltaSales": None,
            "changeStatus": "added",
        },
    ]


def test_recheck_monthly_update_job_marks_missing_worker_stale_failed(
    tmp_path: Path, monkeypatch
) -> None:
    project_root = tmp_path / "project"
    job_root = project_root / "04_Processed_data" / "ops" / "jato_monthly_update_jobs"
    monkeypatch.setattr(jato_monthly_update_service, "PROJECT_ROOT", project_root)
    monkeypatch.setattr(jato_monthly_update_service, "MONTHLY_UPDATE_JOB_ROOT", job_root)
    monkeypatch.setattr(jato_monthly_update_service, "_process_exists", lambda _pid: False)
    monkeypatch.setattr(jato_monthly_update_service, "_thread_is_alive", lambda _job_id: False)
    monkeypatch.setattr(jato_monthly_update_service, "_write_jato_etl_pipeline_status", lambda _state: None)

    job_id = "jato-update-stale"
    upload_path = job_root / job_id / "uploads" / "patch.xlsx"
    upload_path.parent.mkdir(parents=True, exist_ok=True)
    upload_path.write_bytes(b"fake")
    state = jato_monthly_update_service._prepare_initial_job_state(
        job_id=job_id,
        month="2026-04",
        triggered_by="tester",
        upload_filename="patch.xlsx",
        stored_upload_path=upload_path,
    )
    state["status"] = "running"
    state["phase"] = "raw_compare"
    state["currentProcess"] = {
        "pid": 999999,
        "label": "Raw compare review",
        "command": "python raw_compare.py",
        "startedAt": "2026-05-21T03:00:00+00:00",
        "lastHeartbeatAt": "2026-05-21T03:00:10+00:00",
    }
    jato_monthly_update_service._persist_job_state(state)

    result = jato_monthly_update_service.recheck_jato_monthly_update_job(
        job_id=job_id,
        triggered_by="admin",
    )

    assert result["status"] == "failed"
    assert result["phase"] == "worker_lost"
    assert result["currentProcess"] is None
    assert result["runtimeCheck"]["resolvedAs"] == "reconciled"
    assert "worker" in result["error"]


def test_cancel_monthly_update_job_terminates_process_group(
    tmp_path: Path, monkeypatch
) -> None:
    project_root = tmp_path / "project"
    job_root = project_root / "04_Processed_data" / "ops" / "jato_monthly_update_jobs"
    monkeypatch.setattr(jato_monthly_update_service, "PROJECT_ROOT", project_root)
    monkeypatch.setattr(jato_monthly_update_service, "MONTHLY_UPDATE_JOB_ROOT", job_root)
    monkeypatch.setattr(jato_monthly_update_service, "_write_jato_etl_pipeline_status", lambda _state: None)
    termination = {
        "pid": 12345,
        "sigtermSent": True,
        "sigkillSent": False,
        "processAliveBefore": True,
        "processAliveAfter": False,
    }
    monkeypatch.setattr(
        jato_monthly_update_service,
        "_terminate_process_group",
        lambda _pid, **_kwargs: termination,
    )

    job_id = "jato-update-cancel"
    upload_path = job_root / job_id / "uploads" / "patch.xlsx"
    upload_path.parent.mkdir(parents=True, exist_ok=True)
    upload_path.write_bytes(b"fake")
    state = jato_monthly_update_service._prepare_initial_job_state(
        job_id=job_id,
        month="2026-04",
        triggered_by="tester",
        upload_filename="patch.xlsx",
        stored_upload_path=upload_path,
    )
    state["status"] = "running"
    state["phase"] = "raw_compare"
    state["currentProcess"] = {
        "pid": 12345,
        "label": "Raw compare review",
        "command": "python raw_compare.py",
        "startedAt": "2026-05-21T03:00:00+00:00",
        "lastHeartbeatAt": "2026-05-21T03:00:10+00:00",
    }
    jato_monthly_update_service._persist_job_state(state)

    result = jato_monthly_update_service.cancel_jato_monthly_update_job(
        job_id=job_id,
        triggered_by="admin",
    )

    assert result["status"] == "cancelled"
    assert result["phase"] == "cancelled"
    assert result["currentProcess"] is None
    assert result["cancellation"]["cancelledBy"] == "admin"
    assert result["cancellation"]["termination"] == termination
    assert "Cancelled by admin during raw_compare" == result["error"]


@pytest.mark.parametrize(
    ("operation", "stops", "expected"),
    [
        (None, True, "cancelled"),
        ("review_refresh", True, "success"),
        ("smart_merge_resume", True, "success"),
        (None, False, None),
        ("review_refresh", False, None),
        ("publish", True, None),
        ("rollback", True, None),
    ],
)
def test_busy_termination_controls_new_work_and_cleanup(
    tmp_path: Path, monkeypatch, operation: str | None, stops: bool, expected: str | None,
) -> None:
    service = jato_monthly_update_service
    project, _, _ = _configure_raw_roots(tmp_path, monkeypatch)
    monkeypatch.setattr(service, "MONTHLY_UPDATE_JOB_ROOT", project / "jobs")
    monkeypatch.setattr(service, "_write_jato_etl_pipeline_status", lambda _state: None)
    job_id = "jato-update-busy"
    upload = project / "jobs" / job_id / "uploads" / "patch.xlsx"
    upload.parent.mkdir(parents=True)
    upload.write_bytes(b"test upload")
    state = service._prepare_initial_job_state(
        job_id=job_id, month="2026-10", triggered_by="tester",
        upload_filename="patch.xlsx", stored_upload_path=upload,
    )
    pid = 913424
    live = {pid}
    identity = {"startTimeTicks": "42", "cmdlineSha256": "a" * 64}
    state.update(status="success" if operation else "running", workerPid=pid, workerIdentity=identity)
    if operation:
        state["pendingOperation"] = {"type": operation, "status": "running"}
    service._persist_job_state(state)
    monkeypatch.setattr(service, "_process_exists", lambda candidate: candidate in live)
    monkeypatch.setattr(service, "_process_identity_matches", lambda **_: (True, identity))
    stops_requested: list[int] = []

    def stop(candidate, **kwargs):
        assert kwargs == {"expected_identity": identity, "process_group": False}
        stops_requested.append(candidate)
        if stops:
            live.remove(candidate)
        return {"pid": candidate, "processAliveAfter": not stops}

    monkeypatch.setattr(service, "_terminate_process_group", stop)
    assert service._inspect_monthly_update_activity()["busy"]
    with pytest.raises(HTTPException, match="运行中的月更任务"):
        service.run_jato_monthly_update_cleanup(triggered_by="admin")
    if expected is None:
        with pytest.raises(HTTPException) as refused:
            service.cancel_jato_monthly_update_job(job_id=job_id, triggered_by="admin")
        assert refused.value.status_code == 409
        assert stops_requested == ([] if operation in {"publish", "rollback"} else [pid])
        assert service._load_job_state(job_id)["workerPid"] == pid
        assert service._inspect_monthly_update_activity()["busy"]
        assert upload.is_file()
        return

    result = service.cancel_jato_monthly_update_job(job_id=job_id, triggered_by="admin")
    assert result["status"] == expected
    assert stops_requested == [pid]
    assert not service._inspect_monthly_update_activity()["busy"]
    if operation:
        assert result["pendingOperation"]["status"] == "failed"
        assert result["pendingOperation"]["phase"] == "cancelled"
    with service._monthly_update_worker_start_window(action="启动新任务"):
        pass
    cleaned = service.run_jato_monthly_update_cleanup(triggered_by="admin")
    assert cleaned["removedJobUploadDirCount"] == 1
    assert not upload.exists()
    assert service._load_job_state(job_id)["status"] == expected


def test_publish_monthly_update_job_blocks_cancelled_job(
    tmp_path: Path, monkeypatch
) -> None:
    project_root = tmp_path / "project"
    job_root = project_root / "04_Processed_data" / "ops" / "jato_monthly_update_jobs"
    monkeypatch.setattr(jato_monthly_update_service, "PROJECT_ROOT", project_root)
    monkeypatch.setattr(jato_monthly_update_service, "MONTHLY_UPDATE_JOB_ROOT", job_root)

    job_id = "jato-update-cancelled"
    upload_path = job_root / job_id / "uploads" / "patch.xlsx"
    upload_path.parent.mkdir(parents=True, exist_ok=True)
    upload_path.write_bytes(b"fake")
    state = jato_monthly_update_service._prepare_initial_job_state(
        job_id=job_id,
        month="2026-04",
        triggered_by="tester",
        upload_filename="patch.xlsx",
        stored_upload_path=upload_path,
    )
    state["status"] = "cancelled"
    state["phase"] = "cancelled"
    jato_monthly_update_service._persist_job_state(state)

    with pytest.raises(HTTPException) as exc_info:
        jato_monthly_update_service.publish_jato_monthly_update_job(
            job_id=job_id,
            triggered_by="publisher",
        )

    assert exc_info.value.status_code == 409
    assert "success/completed" in str(exc_info.value.detail)


def test_publish_monthly_update_job_promotes_staging_outputs(
    tmp_path: Path, monkeypatch
) -> None:
    project_root = tmp_path / "project"
    processed_root = project_root / "04_Processed_data"
    job_root = processed_root / "ops" / "jato_monthly_update_jobs"
    monkeypatch.setattr(jato_monthly_update_service, "PROJECT_ROOT", project_root)
    monkeypatch.setattr(jato_monthly_update_service, "MONTHLY_UPDATE_JOB_ROOT", job_root)

    active_partition = processed_root / "partitioned_dataset_v1"
    active_partition.mkdir(parents=True, exist_ok=True)
    _write_dataset_parquet(
        processed_root / "jato_full_archive.parquet",
        [
            {
                "国家": "瑞典",
                "Make": "VOLVO",
                "Model": "EX30",
                "2026 Jan": 10,
            }
        ],
    )
    (processed_root / "manifest.json").write_text('{"version":"old"}', encoding="utf-8")
    (processed_root / "dataset_fingerprint.json").write_text('{"hash":"old"}', encoding="utf-8")
    (processed_root / "refresh_job_report.json").write_text('{"jobStatus":"old"}', encoding="utf-8")
    (active_partition / "part-000.parquet").write_text("old-partition", encoding="utf-8")

    staging_root = processed_root / "staging" / "2026-03-mixed"
    staging_partition = staging_root / "partitioned_dataset_v1"
    staging_partition.mkdir(parents=True, exist_ok=True)
    _write_dataset_parquet(
        staging_root / "jato_full_archive.parquet",
        [
            {
                "国家": "瑞典",
                "Make": "VOLVO",
                "Model": "EX30",
                "2026 Jan": 10,
                "2026 Mar": 12,
            }
        ],
    )
    (staging_root / "manifest.json").write_text('{"version":"new"}', encoding="utf-8")
    (staging_root / "dataset_fingerprint.json").write_text('{"hash":"new"}', encoding="utf-8")
    (staging_root / "refresh_job_report.json").write_text('{"jobStatus":"success"}', encoding="utf-8")
    (staging_partition / "part-000.parquet").write_text("new-partition", encoding="utf-8")

    job_id = "jato-update-publish"
    upload_path = job_root / job_id / "uploads" / "patch.xlsx"
    upload_path.parent.mkdir(parents=True, exist_ok=True)
    upload_path.write_bytes(b"fake")
    state = jato_monthly_update_service._prepare_initial_job_state(
        job_id=job_id,
        month="2026-03",
        triggered_by="tester",
        upload_filename="patch.xlsx",
        stored_upload_path=upload_path,
    )
    state["status"] = "success"
    state["phase"] = "completed"
    state["artifacts"] = {
        "stagingOutputPath": "04_Processed_data/staging/2026-03-mixed/jato_full_archive.parquet",
        "manifestPath": "04_Processed_data/staging/2026-03-mixed/manifest.json",
        "partitionOutputPath": "04_Processed_data/staging/2026-03-mixed/partitioned_dataset_v1",
        "fingerprintPath": "04_Processed_data/staging/2026-03-mixed/dataset_fingerprint.json",
        "refreshReportPath": "04_Processed_data/staging/2026-03-mixed/refresh_job_report.json",
    }
    state["summaries"] = {"refresh": {"jobStatus": "success"}}
    staged_summaries = _attach_staged_summaries_bundle(
        state=state,
        project_root=project_root,
        staging_root=staging_root,
        candidate_rows=1,
    )
    _approve_candidate_state(state)
    jato_monthly_update_service._persist_job_state(state)
    evidence_calls = []
    cache_invalidation = {
        "marketScanDeckLocal": {"enabled": True, "clearedCount": 1},
        "marketScanDeckRedis": {"enabled": True, "deletedCount": 2},
    }
    monkeypatch.setattr(
        jato_monthly_update_service,
        "_invalidate_jato_publish_runtime_caches",
        lambda: cache_invalidation,
    )
    monkeypatch.setattr(
        jato_monthly_update_service,
        "_write_jato_publish_cache_invalidation_evidence",
        lambda **kwargs: evidence_calls.append(kwargs),
    )
    monkeypatch.setattr(
        jato_monthly_update_service,
        "_launch_job_thread",
        lambda _job_id: None,
    )
    monkeypatch.setattr(
        jato_monthly_update_service,
        "_validate_candidate_full_bundle",
        lambda **_kwargs: {},
    )

    queued = jato_monthly_update_service.publish_jato_monthly_update_job(
        job_id=job_id,
        triggered_by="publisher",
    )
    assert queued["pendingOperation"]["type"] == "publish"
    assert queued["pendingOperation"]["status"] == "queued"
    assert queued["publication"] is None

    worker_result = jato_monthly_update_service.run_jato_monthly_update_worker_once()
    assert worker_result["processedJobId"] == job_id
    published = jato_monthly_update_service.get_jato_monthly_update_job(job_id)

    assert published["pendingOperation"]["status"] == "success"
    assert published["publication"]["publishedBy"] == "publisher"
    assert published["publication"]["backupDir"].startswith("04_Processed_data/.refresh_backups/manual-promote-")
    assert published["publication"]["cacheInvalidation"] == cache_invalidation
    assert evidence_calls[0]["job_id"] == job_id
    assert evidence_calls[0]["cache_invalidation"] == cache_invalidation
    assert pd.read_parquet(processed_root / "jato_full_archive.parquet").to_dict("records") == [
        {
            "国家": "瑞典",
            "Make": "VOLVO",
            "Model": "EX30",
            "2026 Jan": 10,
            "2026 Mar": 12,
        }
    ]
    assert json.loads(
        (processed_root / "manifest.json").read_text(encoding="utf-8")
    ) == {"version": "new", "rows": 1}
    assert (processed_root / "dataset_fingerprint.json").read_text(encoding="utf-8") == '{"hash":"new"}'
    assert (processed_root / "refresh_job_report.json").read_text(encoding="utf-8") == '{"jobStatus":"success"}'
    assert (active_partition / "part-000.parquet").read_text(encoding="utf-8") == "new-partition"
    active_summaries_manifest = json.loads(
        (
            processed_root / "summaries" / "summaries_manifest.json"
        ).read_text(encoding="utf-8")
    )
    staged_summaries_manifest = json.loads(
        (staged_summaries / "summaries_manifest.json").read_text(
            encoding="utf-8"
        )
    )
    assert active_summaries_manifest["originalRowCount"] == 1
    assert active_summaries_manifest["precomputeMode"] == "full"
    assert active_summaries_manifest["lineage"] == (
        staged_summaries_manifest["lineage"]
    )
    active_summary_entry = active_summaries_manifest["summaries"][
        "country_monthly_sales"
    ]
    assert Path(active_summary_entry["csv"]).parent == processed_root / "summaries"
    assert Path(active_summary_entry["parquet"]).parent == processed_root / "summaries"

    backup_dir = project_root / published["publication"]["backupDir"]
    assert pd.read_parquet(backup_dir / "jato_full_archive.parquet").to_dict("records") == [
        {
            "国家": "瑞典",
            "Make": "VOLVO",
            "Model": "EX30",
            "2026 Jan": 10,
        }
    ]
    assert (backup_dir / "manifest.json").read_text(encoding="utf-8") == '{"version":"old"}'
    assert (backup_dir / "dataset_fingerprint.json").read_text(encoding="utf-8") == '{"hash":"old"}'
    assert (backup_dir / "refresh_job_report.json").read_text(encoding="utf-8") == '{"jobStatus":"old"}'
    assert (backup_dir / "partitioned_dataset_v1" / "part-000.parquet").read_text(encoding="utf-8") == "old-partition"


def _prepare_duplicate_guard_publish_job(
    *,
    tmp_path: Path,
    monkeypatch,
    job_id: str,
) -> tuple[Path, Path]:
    project_root = tmp_path / "project"
    processed_root = project_root / "04_Processed_data"
    job_root = (
        processed_root / "ops" / "jato_monthly_update_jobs"
    )
    monkeypatch.setattr(
        jato_monthly_update_service,
        "PROJECT_ROOT",
        project_root,
    )
    monkeypatch.setattr(
        jato_monthly_update_service,
        "MONTHLY_UPDATE_JOB_ROOT",
        job_root,
    )

    active_partition = processed_root / "partitioned_dataset_v1"
    active_partition.mkdir(parents=True, exist_ok=True)
    _write_dataset_parquet(
        processed_root / "jato_full_archive.parquet",
        [
            {
                "国家": "奥地利",
                "Make": "LEGACY",
                "Model": "DUPLICATE",
                "2026 Jan": 1,
            },
            {
                "国家": "奥地利",
                "Make": "LEGACY",
                "Model": "DUPLICATE",
                "2026 Jan": 2,
            },
        ],
    )
    (processed_root / "manifest.json").write_text(
        '{"version":"active"}',
        encoding="utf-8",
    )
    (processed_root / "dataset_fingerprint.json").write_text(
        '{"hash":"active"}',
        encoding="utf-8",
    )
    (processed_root / "refresh_job_report.json").write_text(
        '{"jobStatus":"active"}',
        encoding="utf-8",
    )
    (active_partition / "part-000.parquet").write_text(
        "active-partition",
        encoding="utf-8",
    )

    staging_root = processed_root / "staging" / "duplicate-guard"
    staging_partition = staging_root / "partitioned_dataset_v1"
    staging_partition.mkdir(parents=True, exist_ok=True)
    _write_dataset_parquet(
        staging_root / "jato_full_archive.parquet",
        [
            {
                "国家": "奥地利",
                "Make": "LEGACY",
                "Model": "DUPLICATE",
                "2026 Jan": 1,
                "2026 Jun": 0,
            },
            {
                "国家": "奥地利",
                "Make": "LEGACY",
                "Model": "DUPLICATE",
                "2026 Jan": 2,
                "2026 Jun": 0,
            },
        ],
    )
    (staging_root / "manifest.json").write_text(
        '{"version":"candidate"}',
        encoding="utf-8",
    )
    (staging_root / "dataset_fingerprint.json").write_text(
        '{"hash":"candidate"}',
        encoding="utf-8",
    )
    (staging_root / "refresh_job_report.json").write_text(
        '{"jobStatus":"success"}',
        encoding="utf-8",
    )
    (staging_partition / "part-000.parquet").write_text(
        "candidate-partition",
        encoding="utf-8",
    )

    upload_path = job_root / job_id / "uploads" / "patch.xlsx"
    upload_path.parent.mkdir(parents=True, exist_ok=True)
    upload_path.write_bytes(b"fake")
    state = jato_monthly_update_service._prepare_initial_job_state(
        job_id=job_id,
        month="2026-06",
        triggered_by="tester",
        upload_filename="patch.xlsx",
        stored_upload_path=upload_path,
    )
    state["status"] = "success"
    state["phase"] = "completed"
    state["artifacts"] = {
        "stagingOutputPath": (
            "04_Processed_data/staging/duplicate-guard/"
            "jato_full_archive.parquet"
        ),
        "manifestPath": (
            "04_Processed_data/staging/duplicate-guard/manifest.json"
        ),
        "partitionOutputPath": (
            "04_Processed_data/staging/duplicate-guard/"
            "partitioned_dataset_v1"
        ),
        "fingerprintPath": (
            "04_Processed_data/staging/duplicate-guard/"
            "dataset_fingerprint.json"
        ),
        "refreshReportPath": (
            "04_Processed_data/staging/duplicate-guard/"
            "refresh_job_report.json"
        ),
    }
    state["summaries"] = {"refresh": {"jobStatus": "success"}}
    _attach_staged_summaries_bundle(
        state=state,
        project_root=project_root,
        staging_root=staging_root,
        candidate_rows=2,
    )
    _approve_candidate_state(state)
    jato_monthly_update_service._persist_job_state(state)
    monkeypatch.setattr(
        jato_monthly_update_service,
        "_launch_job_thread",
        lambda _job_id: None,
    )
    monkeypatch.setattr(
        jato_monthly_update_service,
        "_validate_candidate_full_bundle",
        lambda **_kwargs: {},
    )
    return project_root, processed_root


def test_publish_worker_duplicate_guard_blocks_before_active_switch(
    tmp_path: Path,
    monkeypatch,
) -> None:
    job_id = "jato-update-duplicate-block"
    project_root, processed_root = _prepare_duplicate_guard_publish_job(
        tmp_path=tmp_path,
        monkeypatch=monkeypatch,
        job_id=job_id,
    )
    active_parquet_before = (
        processed_root / "jato_full_archive.parquet"
    ).read_bytes()
    active_manifest_before = (
        processed_root / "manifest.json"
    ).read_bytes()
    active_partition_before = (
        processed_root
        / "partitioned_dataset_v1"
        / "part-000.parquet"
    ).read_bytes()
    swap_calls: list[dict[str, object]] = []
    monkeypatch.setattr(
        jato_monthly_update_service,
        "_publish_duplicate_configuration_assessment",
        lambda **_kwargs: {
            "blocking": [
                {
                    "country": "奥地利",
                    "duplicateRows": 2,
                    "duplicateGroupCount": 1,
                    "keyColumnCount": 4,
                    "duplicateStatus": (
                        "untouched_country_content_changed"
                    ),
                }
            ],
            "inherited": [],
            "guard": {
                "status": "fail",
                "policy": "exact_untouched_country_content_only",
            },
        },
    )
    monkeypatch.setattr(
        jato_monthly_update_service,
        "_swap_staged_active_bundle",
        lambda **kwargs: swap_calls.append(kwargs),
    )

    queued = jato_monthly_update_service.publish_jato_monthly_update_job(
        job_id=job_id,
        triggered_by="publisher",
    )
    assert queued["pendingOperation"]["status"] == "queued"
    jato_monthly_update_service.run_jato_monthly_update_worker_once()
    failed = jato_monthly_update_service.get_jato_monthly_update_job(
        job_id
    )

    assert failed["pendingOperation"]["status"] == "failed"
    failure = failed["pendingOperation"]["failureDigest"]
    assert failure["category"] == "safety_gate"
    assert failure["technicalDetail"]["blockerType"] == (
        "duplicate_configurations"
    )
    assert "平台管理员检查 Smart Merge" in failure["sourceFeedback"]
    assert failed["publication"] is None
    assert swap_calls == []
    assert (
        processed_root / "jato_full_archive.parquet"
    ).read_bytes() == active_parquet_before
    assert (
        processed_root / "manifest.json"
    ).read_bytes() == active_manifest_before
    assert (
        processed_root
        / "partitioned_dataset_v1"
        / "part-000.parquet"
    ).read_bytes() == active_partition_before
    backup_root = project_root / "04_Processed_data" / ".refresh_backups"
    assert not list(backup_root.glob(f"manual-promote-{job_id}-*"))


def test_publish_worker_keeps_configuration_warnings_nonblocking(
    tmp_path: Path,
    monkeypatch,
) -> None:
    job_id = "jato-update-duplicate-inherited"
    _project_root, processed_root = _prepare_duplicate_guard_publish_job(
        tmp_path=tmp_path,
        monkeypatch=monkeypatch,
        job_id=job_id,
    )
    inherited = {
        "country": "奥地利",
        "duplicateRows": 2,
        "duplicateGroupCount": 1,
        "keyColumnCount": 4,
        "duplicateFingerprint": "c" * 64,
        "activeDuplicateFingerprint": "d" * 64,
        "contentFingerprint": "e" * 64,
        "duplicateStatus": "unchanged_active_duplicate",
    }
    guard = {
        "status": "pass",
        "policy": "exact_untouched_country_content_only",
        "targetCountries": ["德国"],
        "untouchedCountries": ["奥地利"],
    }
    monkeypatch.setattr(
        jato_monthly_update_service,
        "_publish_duplicate_configuration_assessment",
        lambda **_kwargs: {
            "blocking": [],
            "warnings": [{
                "country": "德国", "duplicateRows": 2, "duplicateGroupCount": 1,
            }],
            "inherited": [inherited],
            "guard": guard,
        },
    )
    for gate_name in (
        "_find_publish_historical_sales_changes",
        "_find_publish_historical_configuration_changes",
        "_find_publish_country_regressions",
        "_find_publish_sales_doubling_anomalies",
    ):
        monkeypatch.setattr(
            jato_monthly_update_service,
            gate_name,
            lambda **_kwargs: [],
        )
    monkeypatch.setattr(
        jato_monthly_update_service,
        "_invalidate_jato_publish_runtime_caches",
        lambda: {"status": "cleared"},
    )
    monkeypatch.setattr(
        jato_monthly_update_service,
        "_write_jato_publish_cache_invalidation_evidence",
        lambda **_kwargs: None,
    )

    jato_monthly_update_service.publish_jato_monthly_update_job(
        job_id=job_id,
        triggered_by="publisher",
    )
    jato_monthly_update_service.run_jato_monthly_update_worker_once()
    published = jato_monthly_update_service.get_jato_monthly_update_job(
        job_id
    )

    assert published["pendingOperation"]["status"] == "success"
    publication = published["publication"]
    assert publication["duplicateConfigurationGuard"] == guard
    assert publication["inheritedDuplicateConfigurations"] == [inherited]
    assert "Publish: SC004 配置指纹相同，保留各条记录：德国" in (
        jato_monthly_update_service._job_log_path(job_id).read_text()
    )
    assert pd.read_parquet(
        processed_root / "jato_full_archive.parquet"
    )["2026 Jun"].tolist() == [0, 0]


def test_publish_monthly_update_job_blocks_historical_month_removal(
    tmp_path: Path, monkeypatch
) -> None:
    project_root = tmp_path / "project"
    processed_root = project_root / "04_Processed_data"
    job_root = processed_root / "ops" / "jato_monthly_update_jobs"
    monkeypatch.setattr(jato_monthly_update_service, "PROJECT_ROOT", project_root)
    monkeypatch.setattr(jato_monthly_update_service, "MONTHLY_UPDATE_JOB_ROOT", job_root)

    active_partition = processed_root / "partitioned_dataset_v1"
    active_partition.mkdir(parents=True, exist_ok=True)
    _write_dataset_parquet(
        processed_root / "jato_full_archive.parquet",
        [
            {"国家": "瑞典", "Model": "EX30", "2026 Jan": 10, "2026 Mar": 20},
            {"国家": "德国", "Model": "ID.4", "2026 Jan": 11, "2026 Mar": 21},
        ],
    )
    (processed_root / "manifest.json").write_text(
        '{"version":"active"}',
        encoding="utf-8",
    )
    (processed_root / "dataset_fingerprint.json").write_text(
        '{"hash":"active"}',
        encoding="utf-8",
    )
    (processed_root / "refresh_job_report.json").write_text(
        '{"jobStatus":"active"}',
        encoding="utf-8",
    )
    (active_partition / "part-000.parquet").write_text(
        "active-partition",
        encoding="utf-8",
    )

    staging_root = processed_root / "staging" / "2026-03-mixed"
    staging_partition = staging_root / "partitioned_dataset_v1"
    staging_partition.mkdir(parents=True, exist_ok=True)
    _write_dataset_parquet(
        staging_root / "jato_full_archive.parquet",
        [
            {"国家": "瑞典", "Model": "EX30", "2026 Jan": 10},
            {"国家": "德国", "Model": "ID.4", "2026 Jan": 11, "2026 Mar": 21},
        ],
    )
    (staging_root / "manifest.json").write_text(
        '{"version":"candidate"}',
        encoding="utf-8",
    )
    (staging_root / "dataset_fingerprint.json").write_text(
        '{"hash":"candidate"}',
        encoding="utf-8",
    )
    (staging_root / "refresh_job_report.json").write_text(
        '{"jobStatus":"success"}',
        encoding="utf-8",
    )
    (staging_partition / "part-000.parquet").write_text(
        "candidate-partition",
        encoding="utf-8",
    )

    job_id = "jato-update-regression"
    upload_path = job_root / job_id / "uploads" / "patch.xlsx"
    upload_path.parent.mkdir(parents=True, exist_ok=True)
    upload_path.write_bytes(b"fake")
    state = jato_monthly_update_service._prepare_initial_job_state(
        job_id=job_id,
        month="2026-03",
        triggered_by="tester",
        upload_filename="patch.xlsx",
        stored_upload_path=upload_path,
    )
    state["status"] = "success"
    state["phase"] = "completed"
    state["artifacts"] = {
        "stagingOutputPath": "04_Processed_data/staging/2026-03-mixed/jato_full_archive.parquet",
        "manifestPath": "04_Processed_data/staging/2026-03-mixed/manifest.json",
        "partitionOutputPath": "04_Processed_data/staging/2026-03-mixed/partitioned_dataset_v1",
        "fingerprintPath": "04_Processed_data/staging/2026-03-mixed/dataset_fingerprint.json",
        "refreshReportPath": "04_Processed_data/staging/2026-03-mixed/refresh_job_report.json",
    }
    state["summaries"] = {"refresh": {"jobStatus": "success"}}
    _attach_staged_summaries_bundle(
        state=state,
        project_root=project_root,
        staging_root=staging_root,
        candidate_rows=2,
    )
    _approve_candidate_state(state)
    jato_monthly_update_service._persist_job_state(state)
    monkeypatch.setattr(
        jato_monthly_update_service,
        "_launch_job_thread",
        lambda _job_id: None,
    )
    monkeypatch.setattr(
        jato_monthly_update_service,
        "_validate_candidate_full_bundle",
        lambda **_kwargs: {},
    )

    queued = jato_monthly_update_service.publish_jato_monthly_update_job(
        job_id=job_id,
        triggered_by="publisher",
    )
    assert queued["pendingOperation"]["status"] == "queued"
    jato_monthly_update_service.run_jato_monthly_update_worker_once()
    failed = jato_monthly_update_service.get_jato_monthly_update_job(job_id)

    assert failed["pendingOperation"]["status"] == "failed"
    failure_digest = failed["pendingOperation"]["failureDigest"]
    assert failure_digest["category"] == "safety_gate"
    assert failure_digest["technicalDetail"]["blockerType"] == "historical_sales_changed"
    assert failure_digest["technicalDetail"]["changes"][0]["country"] == "瑞典"
    assert "不能累加或重写历史" in failure_digest["message"]


def test_publish_monthly_update_job_blocks_historical_sales_doubling_before_switch(
    tmp_path: Path, monkeypatch
) -> None:
    project_root = tmp_path / "project"
    processed_root = project_root / "04_Processed_data"
    job_root = processed_root / "ops" / "jato_monthly_update_jobs"
    monkeypatch.setattr(jato_monthly_update_service, "PROJECT_ROOT", project_root)
    monkeypatch.setattr(jato_monthly_update_service, "MONTHLY_UPDATE_JOB_ROOT", job_root)

    active_partition = processed_root / "partitioned_dataset_v1"
    active_partition.mkdir(parents=True, exist_ok=True)
    _write_dataset_parquet(
        processed_root / "jato_full_archive.parquet",
        [
            {
                "国家": "瑞典",
                "Model": "EX30",
                "2026 Jan": 16041,
                "2026 Feb": 19341,
                "2026 Mar": 26576,
            }
        ],
    )
    (processed_root / "manifest.json").write_text('{"version":"active"}', encoding="utf-8")
    (processed_root / "dataset_fingerprint.json").write_text('{"hash":"active"}', encoding="utf-8")
    (processed_root / "refresh_job_report.json").write_text('{"jobStatus":"active"}', encoding="utf-8")
    (active_partition / "part-000.parquet").write_text("active-partition", encoding="utf-8")

    staging_root = processed_root / "staging" / "2026-03-mixed"
    staging_partition = staging_root / "partitioned_dataset_v1"
    staging_partition.mkdir(parents=True, exist_ok=True)
    _write_dataset_parquet(
        staging_root / "jato_full_archive.parquet",
        [
            {
                "国家": "瑞典",
                "Model": "EX30",
                "2026 Jan": 32082,
                "2026 Feb": 38682,
                "2026 Mar": 53152,
            }
        ],
    )
    (staging_root / "manifest.json").write_text('{"version":"candidate"}', encoding="utf-8")
    (staging_root / "dataset_fingerprint.json").write_text('{"hash":"candidate"}', encoding="utf-8")
    (staging_root / "refresh_job_report.json").write_text('{"jobStatus":"success"}', encoding="utf-8")
    (staging_partition / "part-000.parquet").write_text("candidate-partition", encoding="utf-8")

    job_id = "jato-update-doubled"
    upload_path = job_root / job_id / "uploads" / "patch.xlsx"
    upload_path.parent.mkdir(parents=True, exist_ok=True)
    upload_path.write_bytes(b"fake")
    state = jato_monthly_update_service._prepare_initial_job_state(
        job_id=job_id,
        month="2026-03",
        triggered_by="tester",
        upload_filename="patch.xlsx",
        stored_upload_path=upload_path,
    )
    state["status"] = "success"
    state["phase"] = "completed"
    state["artifacts"] = {
        "stagingOutputPath": "04_Processed_data/staging/2026-03-mixed/jato_full_archive.parquet",
        "manifestPath": "04_Processed_data/staging/2026-03-mixed/manifest.json",
        "partitionOutputPath": "04_Processed_data/staging/2026-03-mixed/partitioned_dataset_v1",
        "fingerprintPath": "04_Processed_data/staging/2026-03-mixed/dataset_fingerprint.json",
        "refreshReportPath": "04_Processed_data/staging/2026-03-mixed/refresh_job_report.json",
    }
    state["summaries"] = {"refresh": {"jobStatus": "success"}}
    _attach_staged_summaries_bundle(
        state=state,
        project_root=project_root,
        staging_root=staging_root,
        candidate_rows=1,
    )
    _approve_candidate_state(state)
    jato_monthly_update_service._persist_job_state(state)
    monkeypatch.setattr(
        jato_monthly_update_service,
        "_launch_job_thread",
        lambda _job_id: None,
    )
    monkeypatch.setattr(
        jato_monthly_update_service,
        "_validate_candidate_full_bundle",
        lambda **_kwargs: {},
    )

    queued = jato_monthly_update_service.publish_jato_monthly_update_job(
        job_id=job_id,
        triggered_by="publisher",
    )
    assert queued["pendingOperation"]["status"] == "queued"
    jato_monthly_update_service.run_jato_monthly_update_worker_once()
    failed = jato_monthly_update_service.get_jato_monthly_update_job(job_id)

    assert failed["pendingOperation"]["status"] == "failed"
    failure_digest = failed["pendingOperation"]["failureDigest"]
    assert failure_digest["technicalDetail"]["blockerType"] == "historical_sales_changed"
    assert failure_digest["technicalDetail"]["changes"][0]["country"] == "瑞典"
    assert "不能累加或重写历史" in failure_digest["message"]
    active_records = pd.read_parquet(
        processed_root / "jato_full_archive.parquet"
    ).to_dict("records")
    assert active_records == [
        {
            "国家": "瑞典",
            "Model": "EX30",
            "2026 Jan": 16041,
            "2026 Feb": 19341,
            "2026 Mar": 26576,
        }
    ]


def test_rollback_monthly_update_job_restores_publish_backup(
    tmp_path: Path, monkeypatch
) -> None:
    project_root = tmp_path / "project"
    processed_root = project_root / "04_Processed_data"
    job_root = processed_root / "ops" / "jato_monthly_update_jobs"
    monkeypatch.setattr(jato_monthly_update_service, "PROJECT_ROOT", project_root)
    monkeypatch.setattr(jato_monthly_update_service, "MONTHLY_UPDATE_JOB_ROOT", job_root)

    active_partition = processed_root / "partitioned_dataset_v1"
    active_partition.mkdir(parents=True, exist_ok=True)
    (processed_root / "jato_full_archive.parquet").write_text("bad-parquet", encoding="utf-8")
    (processed_root / "manifest.json").write_text('{"version":"bad"}', encoding="utf-8")
    (processed_root / "dataset_fingerprint.json").write_text('{"hash":"bad"}', encoding="utf-8")
    (processed_root / "refresh_job_report.json").write_text('{"jobStatus":"bad"}', encoding="utf-8")
    (active_partition / "part-000.parquet").write_text("bad-partition", encoding="utf-8")

    backup_dir = processed_root / ".refresh_backups" / "manual-promote-jato-update-publish-20260420-120233"
    (backup_dir / "partitioned_dataset_v1").mkdir(parents=True, exist_ok=True)
    (backup_dir / "jato_full_archive.parquet").write_text("good-parquet", encoding="utf-8")
    (backup_dir / "manifest.json").write_text('{"version":"good"}', encoding="utf-8")
    (backup_dir / "dataset_fingerprint.json").write_text('{"hash":"good"}', encoding="utf-8")
    (backup_dir / "refresh_job_report.json").write_text('{"jobStatus":"good"}', encoding="utf-8")
    (backup_dir / "partitioned_dataset_v1" / "part-000.parquet").write_text("good-partition", encoding="utf-8")

    job_id = "jato-update-publish"
    upload_path = job_root / job_id / "uploads" / "patch.xlsx"
    upload_path.parent.mkdir(parents=True, exist_ok=True)
    upload_path.write_bytes(b"fake")
    state = jato_monthly_update_service._prepare_initial_job_state(
        job_id=job_id,
        month="2026-03",
        triggered_by="tester",
        upload_filename="patch.xlsx",
        stored_upload_path=upload_path,
    )
    state["status"] = "success"
    state["phase"] = "completed"
    state["publication"] = {
        "publishedAt": "2026-04-20T12:02:33+00:00",
        "publishedBy": "tester",
        "backupDir": "04_Processed_data/.refresh_backups/manual-promote-jato-update-publish-20260420-120233",
        "activeFingerprintAfter": jato_monthly_update_service._active_dataset_version(),
    }
    jato_monthly_update_service._persist_job_state(state)
    monkeypatch.setattr(
        jato_monthly_update_service,
        "_launch_job_thread",
        lambda _job_id: None,
    )

    queued = jato_monthly_update_service.rollback_jato_monthly_update_job(
        job_id=job_id,
        triggered_by="operator",
    )
    assert queued["pendingOperation"]["type"] == "rollback"
    assert queued["pendingOperation"]["status"] == "queued"
    jato_monthly_update_service.run_jato_monthly_update_worker_once()
    rolled_back = jato_monthly_update_service.get_jato_monthly_update_job(job_id)

    assert rolled_back["pendingOperation"]["status"] == "success"
    assert (processed_root / "jato_full_archive.parquet").read_text(encoding="utf-8") == "good-parquet"
    assert (processed_root / "manifest.json").read_text(encoding="utf-8") == '{"version":"good"}'
    assert (processed_root / "dataset_fingerprint.json").read_text(encoding="utf-8") == '{"hash":"good"}'
    assert (processed_root / "refresh_job_report.json").read_text(encoding="utf-8") == '{"jobStatus":"good"}'
    assert (active_partition / "part-000.parquet").read_text(encoding="utf-8") == "good-partition"
    assert rolled_back["publication"]["rolledBackBy"] == "operator"
    assert rolled_back["publication"]["rollbackBackupDir"].startswith(
        "04_Processed_data/.refresh_backups/restore-pre-"
    )
    restore_backup_dir = project_root / rolled_back["publication"]["rollbackBackupDir"]
    assert (restore_backup_dir / "jato_full_archive.parquet").read_text(encoding="utf-8") == "bad-parquet"


def test_publish_monthly_update_job_rejects_republish_after_rollback(
    tmp_path: Path, monkeypatch
) -> None:
    project_root = tmp_path / "project"
    processed_root = project_root / "04_Processed_data"
    job_root = processed_root / "ops" / "jato_monthly_update_jobs"
    monkeypatch.setattr(jato_monthly_update_service, "PROJECT_ROOT", project_root)
    monkeypatch.setattr(jato_monthly_update_service, "MONTHLY_UPDATE_JOB_ROOT", job_root)

    active_partition = processed_root / "partitioned_dataset_v1"
    active_partition.mkdir(parents=True, exist_ok=True)
    _write_dataset_parquet(
        processed_root / "jato_full_archive.parquet",
        [{"国家": "瑞典", "Model": "EX30", "2026 Jan": 10}],
    )
    (processed_root / "manifest.json").write_text('{"version":"old"}', encoding="utf-8")
    (processed_root / "dataset_fingerprint.json").write_text('{"hash":"old"}', encoding="utf-8")
    (processed_root / "refresh_job_report.json").write_text('{"jobStatus":"old"}', encoding="utf-8")
    (active_partition / "part-000.parquet").write_text("old-partition", encoding="utf-8")

    staging_root = processed_root / "staging" / "2026-03-mixed"
    staging_partition = staging_root / "partitioned_dataset_v1"
    staging_partition.mkdir(parents=True, exist_ok=True)
    _write_dataset_parquet(
        staging_root / "jato_full_archive.parquet",
        [{"国家": "瑞典", "Model": "EX30", "2026 Jan": 10, "2026 Mar": 12}],
    )
    (staging_root / "manifest.json").write_text('{"version":"new"}', encoding="utf-8")
    (staging_root / "dataset_fingerprint.json").write_text('{"hash":"new"}', encoding="utf-8")
    (staging_root / "refresh_job_report.json").write_text('{"jobStatus":"success"}', encoding="utf-8")
    (staging_partition / "part-000.parquet").write_text("new-partition", encoding="utf-8")

    job_id = "jato-update-republish"
    upload_path = job_root / job_id / "uploads" / "patch.xlsx"
    upload_path.parent.mkdir(parents=True, exist_ok=True)
    upload_path.write_bytes(b"fake")
    state = jato_monthly_update_service._prepare_initial_job_state(
        job_id=job_id,
        month="2026-03",
        triggered_by="tester",
        upload_filename="patch.xlsx",
        stored_upload_path=upload_path,
    )
    state["status"] = "success"
    state["phase"] = "completed"
    state["artifacts"] = {
        "stagingOutputPath": "04_Processed_data/staging/2026-03-mixed/jato_full_archive.parquet",
        "manifestPath": "04_Processed_data/staging/2026-03-mixed/manifest.json",
        "partitionOutputPath": "04_Processed_data/staging/2026-03-mixed/partitioned_dataset_v1",
        "fingerprintPath": "04_Processed_data/staging/2026-03-mixed/dataset_fingerprint.json",
        "refreshReportPath": "04_Processed_data/staging/2026-03-mixed/refresh_job_report.json",
    }
    state["summaries"] = {"refresh": {"jobStatus": "success"}}
    _attach_staged_summaries_bundle(
        state=state,
        project_root=project_root,
        staging_root=staging_root,
        candidate_rows=1,
    )
    _approve_candidate_state(state)
    state["publication"] = {
        "publishedAt": "2026-04-20T12:02:33+00:00",
        "publishedBy": "tester",
        "backupDir": "04_Processed_data/.refresh_backups/manual-promote-jato-update-republish-20260420-120233",
        "rolledBackAt": "2026-04-20T12:18:45+00:00",
        "rolledBackBy": "tester",
        "rollbackBackupDir": "04_Processed_data/.refresh_backups/restore-pre-jato-update-republish-20260420-121845",
    }
    jato_monthly_update_service._persist_job_state(state)

    with pytest.raises(HTTPException, match="不能复用旧 candidate"):
        jato_monthly_update_service.publish_jato_monthly_update_job(
            job_id=job_id,
            triggered_by="publisher",
        )


@pytest.mark.parametrize(
    ("job_type", "candidate_scope", "country_scope"),
    [
        ("single_country", "target_country_partition_only", ["匈牙利"]),
        ("partial_country", "target_country_partitions_only", ["捷克", "丹麦"]),
    ],
)
def test_country_partition_candidate_cannot_publish(
    tmp_path: Path,
    monkeypatch,
    job_type: str,
    candidate_scope: str,
    country_scope: list[str],
) -> None:
    project_root = tmp_path / "project"
    job_root = project_root / "04_Processed_data" / "ops" / "jato_monthly_update_jobs"
    monkeypatch.setattr(jato_monthly_update_service, "PROJECT_ROOT", project_root)
    monkeypatch.setattr(jato_monthly_update_service, "MONTHLY_UPDATE_JOB_ROOT", job_root)
    job_id = "jato-sc-review-only"
    upload_path = job_root / job_id / "uploads" / "Hungary-2026-05.xlsx"
    upload_path.parent.mkdir(parents=True, exist_ok=True)
    upload_path.write_bytes(b"candidate")
    state = jato_monthly_update_service._prepare_initial_job_state(
        job_id=job_id,
        month="2026-05",
        triggered_by="tester",
        upload_filename=upload_path.name,
        stored_upload_path=upload_path,
    )
    state.update({
        "status": "success",
        "phase": "completed",
        "jobType": job_type,
        "country": country_scope[0] if len(country_scope) == 1 else None,
        "countryScope": country_scope,
        "summaries": {"refresh": {"jobStatus": "success"}},
        "artifacts": {"candidateScope": candidate_scope},
    })
    jato_monthly_update_service._persist_job_state(state)

    with pytest.raises(HTTPException, match="只能 Review"):
        jato_monthly_update_service.publish_jato_monthly_update_job(
            job_id=job_id,
            triggered_by="publisher",
        )


def test_partial_country_review_aggregates_country_findings(monkeypatch) -> None:
    def fake_country_review(
        payload: dict[str, object],
        *,
        candidate_fingerprint: str | None = None,
    ) -> dict[str, object]:
        _ = candidate_fingerprint
        country = str(payload["country"])
        severity = "blocker" if country == "丹麦" else "info"
        return {
            "reviewFindings": [{"severity": severity, "target": country}],
            "compareKeyColumns": ["国家", "Model"],
            "checklistMarkdown": f"- {country}",
            "overlapChangeSummary": [],
            "countryFreshnessSummary": [{"country": country}],
            "countryCoverageSummary": [{"country": country}],
            "countryMonthlySalesSummary": [{"country": country, "rows": []}],
            "timeAxisCheck": {"targetCountry": country},
            "refreshSummary": {"jobStatus": "success"},
            "candidateFingerprint": "fingerprint",
        }

    monkeypatch.setattr(
        jato_monthly_update_service,
        "_build_single_country_review",
        fake_country_review,
    )
    review = jato_monthly_update_service._build_partial_country_review(
        {
            "jobId": "jato-partial",
            "countryScope": ["捷克", "丹麦"],
            "artifacts": {
                "untouchedPartitionCheck": {"status": "pass"},
            },
        }
    )

    assert review["decisionSuggestion"] == "reject_input_batch"
    assert review["sampledCountries"] == ["捷克", "丹麦"]
    assert review["compareKeyColumns"] == ["国家", "Model"]
    assert [item["country"] for item in review["countryFreshnessSummary"]] == ["捷克", "丹麦"]


def test_single_country_schema_contract_downgrades_deprecated_optional_columns() -> None:
    active = pd.DataFrame(
        {
            "国家": ["捷克"],
            "Make": ["SKODA"],
            "Model": ["ENYAQ"],
            "Version name": ["85"],
            "MSRP including delivery charge": [50000.0],
            "Base price": [48000.0],
            "Seating capacity": [5],
            "2026 May": [10],
        }
    )
    candidate = pd.DataFrame(
        {
            "国家": ["捷克"],
            "Make": ["SKODA"],
            "Model": ["ENYAQ"],
            "Version name": ["85"],
            "MSRP规整": [49900.0],
            "2026 May": [10],
            "2026 Jun": [12],
        }
    )

    contract = jato_monthly_update_service._single_country_schema_contract(
        active_frame=active,
        candidate_frame=candidate,
    )

    assert contract["missingDeprecatedOptional"] == [
        "Base price",
        "MSRP including delivery charge",
        "Seating capacity",
    ]
    assert contract["missingMaterial"] == []
    assert contract["extra"] == ["MSRP规整"]


@pytest.mark.parametrize("overlap", [False, True])
def test_forward_month_review_preserves_unprovided_history(overlap: bool) -> None:
    active = pd.DataFrame({
        "国家": ["芬兰"], "Make": ["BRAND"], "Model": ["MODEL"],
        "2023 Jan": [7], "2026 Aug": [10],
    })
    candidate = pd.DataFrame({
        "国家": ["芬兰"], "Make": ["BRAND"], "Model": ["MODEL"],
        "2026 Sep": [12],
    })
    if overlap:
        candidate["2026 Aug"] = 10

    stability = jato_monthly_update_service._single_country_historical_sales_stability(
        country="芬兰", active_frame=active, candidate_frame=candidate,
        active_latest_month="2026 Aug",
        allow_forward_patch=True,
    )

    assert stability["status"] == "pass"
    assert stability["comparedMonthCount"] == int(overlap)
    assert stability["preservedHistoricalMonths"] == (
        ["2023 Jan"] if overlap else ["2023 Jan", "2026 Aug"]
    )


def test_forward_month_review_still_requires_overlap_revision_decision() -> None:
    active = pd.DataFrame({
        "国家": ["芬兰"], "Make": ["BRAND"], "Model": ["MODEL"],
        "2023 Jan": [7], "2026 Aug": [10],
    })
    candidate = active.drop(columns=["2023 Jan"]).assign(**{
        "2026 Aug": [11], "2026 Sep": [12],
    })

    stability = jato_monthly_update_service._single_country_historical_sales_stability(
        country="芬兰", active_frame=active, candidate_frame=candidate,
        active_latest_month="2026 Aug",
        allow_forward_patch=True,
    )

    assert stability["status"] == "fail"
    assert stability["reason"] == "historical_sales_changed"
    assert stability["preservedHistoricalMonths"] == ["2023 Jan"]
    assert stability["historicalReclassification"]["decisionRequired"] is True


def test_same_month_patch_preserves_omitted_history() -> None:
    stability = jato_monthly_update_service._single_country_historical_sales_stability(
        country="芬兰",
        active_frame=pd.DataFrame({"2023 Jan": [7], "2026 Aug": [10]}),
        candidate_frame=pd.DataFrame({"2026 Aug": [10]}),
        active_latest_month="2026 Aug",
        allow_forward_patch=True,
    )
    assert stability["status"] == "pass"
    assert stability["preservedHistoricalMonths"] == ["2023 Jan"]


@pytest.mark.parametrize("complete", [False, True])
def test_partial_review_explains_history_preservation(tmp_path: Path, monkeypatch, complete: bool) -> None:
    active_path = tmp_path / "active.parquet"
    candidate_path = tmp_path / "candidate.parquet"
    active = pd.DataFrame({
        "国家": ["芬兰"], "Make": ["BRAND"], "Model": ["MODEL"],
        "2023 Jan": [7], "2026 Aug": [10],
    })
    active.to_parquet(active_path, index=False)
    active.drop(columns=["2023 Jan"]).assign(**{"2026 Sep": [12]}).to_parquet(
        candidate_path, index=False,
    )
    monkeypatch.setattr(jato_monthly_update_service, "PROJECT_ROOT", tmp_path)
    monkeypatch.setattr(jato_monthly_update_service, "_active_data_paths", lambda: {
        "parquet": active_path, "partition": tmp_path / "no-partitions",
    })

    review = jato_monthly_update_service._build_single_country_review({
        "jobId": "forward-month-review", "country": "芬兰",
        "artifacts": {
            "stagingOutputPath": str(candidate_path),
            "candidateScope": "full_smart_merge" if complete else "target_country_partition_only",
        },
    }, candidate_fingerprint="a" * 64)

    if complete:
        assert review["decisionSuggestion"] == "reject_input_batch"
        finding = next(item for item in review["reviewFindings"] if item["ruleId"] == "SC011")
        assert finding["severity"] == "blocker"
        assert finding["metrics"]["reason"] == "candidate_missing_historical_months"
        return
    assert review["decisionSuggestion"] == "manual_review_required"
    assert not any(item["severity"] == "blocker" for item in review["reviewFindings"])
    finding = next(item for item in review["reviewFindings"] if item["ruleId"] == "SC015")
    assert finding["metrics"]["preservedHistoricalMonths"] == ["2023 Jan"]
    assert "保留" in finding["message"]


def test_review_reports_normalized_duplicates_with_original_sales_samples(
    tmp_path: Path, monkeypatch,
) -> None:
    active_path = tmp_path / "active.parquet"
    candidate_path = tmp_path / "candidate.parquet"
    active = pd.DataFrame({
        "国家": ["芬兰"], "Make": ["KIA"], "Model": ["PICANTO"],
        "Version name": ["LX"], "2026 Jun": [5],
    })
    candidate = pd.concat([
        active.assign(**{"2026 Jul": 2}),
        active.assign(**{"Version name": " lx ", "2026 Jul": 3}),
    ], ignore_index=True)
    active.to_parquet(active_path, index=False)
    candidate.to_parquet(candidate_path, index=False)
    monkeypatch.setattr(jato_monthly_update_service, "PROJECT_ROOT", tmp_path)
    monkeypatch.setattr(jato_monthly_update_service, "_active_data_paths", lambda: {
        "parquet": active_path, "partition": tmp_path / "no-partitions",
    })

    review = jato_monthly_update_service._build_single_country_review({
        "jobId": "normalized-duplicate-review", "country": "芬兰",
        "artifacts": {
            "stagingOutputPath": str(candidate_path),
            "candidateScope": "target_country_partition_only",
        },
    }, candidate_fingerprint="a" * 64)

    finding = next(item for item in review["reviewFindings"] if item["ruleId"] == "SC004")
    assert finding["severity"] == "info"
    assert review["decisionSuggestion"] == "manual_review_required"
    assert finding["metrics"]["duplicateRows"] == 2
    assert [row["2026 Jul"] for row in finding["metrics"]["samples"]] == [2, 3]
    assert "不要直接删行或相加" in finding["sourceFeedback"]
    digest = jato_monthly_update_service._failure_digest_from_exception(
        phase="smart_merging",
        exc=HTTPException(status_code=409, detail={"sourceFeedback": finding["sourceFeedback"]}),
    )
    assert digest["sourceFeedback"] == finding["sourceFeedback"]


def test_duplicate_samples_bound_rows_months_and_serialize_nulls() -> None:
    months = [f"2026 {month}" for month in ("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul")]
    frame = pd.DataFrame({
        "Country": ["Finland"] * 12,
        "Model": ["PICANTO"] * 12,
        "MSRP including delivery charge": [None] * 12,
        **{month: [1] * 12 for month in months},
    })
    samples = jato_monthly_update_service._duplicate_configuration_samples(
        frame, pd.Series(True, index=frame.index), months,
    )
    assert len(samples) == 8
    assert "2026 Jan" not in samples[0]
    assert samples[0]["MSRP including delivery charge"] is None
    json.dumps(samples, allow_nan=False)


def test_historical_sales_stability_identifies_make_reclassification() -> None:
    active = pd.DataFrame(
        {
            "国家": ["捷克", "捷克"],
            "Make": ["DFSK", "FORTHING"],
            "2026 Jan": [2, 3],
        }
    )
    candidate = pd.DataFrame(
        {
            "国家": ["捷克"],
            "Make": ["DFSK"],
            "2026 Jan": [5],
        }
    )

    stability = (
        jato_monthly_update_service._single_country_historical_sales_stability(
            country="捷克",
            active_frame=active,
            candidate_frame=candidate,
            active_latest_month="2026 Jan",
        )
    )
    feedback = jato_monthly_update_service._single_country_source_feedback(
        rule_id="SC011",
        country="捷克",
        metrics=stability,
    )

    assert stability["status"] == "fail"
    assert stability["reason"] == "make_dimension_reclassification"
    assert stability["countryMismatchCount"] == 0
    assert stability["makeMismatchCount"] == 2
    assert stability["impactedMakes"] == ["DFSK", "FORTHING"]
    assert stability["impactedMonths"] == ["2026 Jan"]
    assert feedback is not None
    assert "国家历史月销量总量与 active 一致" in feedback
    assert "DFSK、FORTHING" in feedback
    assert "旧 Make → 新 Make/Model 映射" in feedback


def test_historical_sales_stability_detects_same_make_model_reclassification() -> None:
    active = pd.DataFrame(
        {
            "国家": ["丹麦", "丹麦"],
            "Make": ["AUDI", "AUDI"],
            "Model": ["Q6 E-TRON", "Q6 SPORTBACK E-TRON"],
            "2026 Jan": [1, 0],
        }
    )
    candidate = pd.DataFrame(
        {
            "国家": ["丹麦", "丹麦"],
            "Make": ["AUDI", "AUDI"],
            "Model": ["Q6 E-TRON", "Q6 SPORTBACK E-TRON"],
            "2026 Jan": [0, 1],
        }
    )

    stability = (
        jato_monthly_update_service._single_country_historical_sales_stability(
            country="丹麦",
            active_frame=active,
            candidate_frame=candidate,
            active_latest_month="2026 Jan",
        )
    )

    assert stability["status"] == "fail"
    assert stability["reason"] == "unconfirmed_make_model_reclassification"
    assert stability["countryMismatchCount"] == 0
    assert stability["makeMismatchCount"] == 0
    assert stability["makeModelMismatchCount"] == 2
    assert stability["unconfirmedReclassificationCandidates"] == [
        {
            "source": {"Make": "AUDI", "Model": "Q6 E-TRON"},
            "target": {"Make": "AUDI", "Model": "Q6 SPORTBACK E-TRON"},
            "transferredSales": 1,
            "transferredMonths": ["2026 Jan"],
            "monthlyTransfers": [{"month": "2026 Jan", "sales": 1}],
        }
    ]


LATEST_WASHED_UPLOAD_SHA256 = (
    "c12e4e1a58e7d292eb6aef6bdd9c34d0632449536d5351880c35142fa38b0453"
)


def _confirmed_sc011_compared_months() -> list[str]:
    month_names = (
        "Jan",
        "Feb",
        "Mar",
        "Apr",
        "May",
        "Jun",
        "Jul",
        "Aug",
        "Sep",
        "Oct",
        "Nov",
        "Dec",
    )
    compared_months = [
        f"{year} {month}"
        for year in (2023, 2024, 2025)
        for month in month_names
    ] + ["2026 Jan", "2026 Feb", "2026 Mar"]
    return compared_months


def _confirmed_t5_reclassification_frames() -> tuple[pd.DataFrame, pd.DataFrame]:
    compared_months = _confirmed_sc011_compared_months()
    expected_transfer = {
        "2025 Apr": 3,
        "2025 May": 3,
        "2025 Jun": 8,
        "2025 Jul": 4,
        "2025 Aug": 4,
        "2025 Sep": 6,
        "2025 Nov": 3,
        "2025 Dec": 19,
        "2026 Jan": 1,
    }
    transfer = {
        month: expected_transfer.get(month, 0)
        for month in compared_months
    }
    zero_sales = {month: 0 for month in compared_months}
    active = pd.DataFrame([
        {
            "国家": "捷克",
            "Make": "FORTHING",
            "Model": "T5",
            **transfer,
        },
        {
            "国家": "捷克",
            "Make": "DFSK",
            "Model": "T5 EVO",
            **zero_sales,
        },
        {
            "国家": "捷克",
            "Make": "FORTHING",
            "Model": "T5 EVO",
            **zero_sales,
        },
    ])
    candidate = pd.DataFrame([
        {
            "国家": "捷克",
            "Make": "DFSK",
            "Model": "T5 EVO",
            **transfer,
        },
        {
            "国家": "捷克",
            "Make": "FORTHING",
            "Model": "T5 EVO",
            **zero_sales,
        },
    ])
    return active, candidate


def _confirmed_country_reclassification_frames(
    country: str,
) -> tuple[pd.DataFrame, pd.DataFrame, list[dict[str, object]]]:
    compared_months = _confirmed_sc011_compared_months()
    rules = [
        rule
        for rule in jato_monthly_update_service.CONFIRMED_SC011_RECLASSIFICATIONS
        if rule["country"] == country
    ]
    active_rows: list[dict[str, object]] = []
    candidate_rows: list[dict[str, object]] = []
    for rule in rules:
        source = rule["source"]
        target = rule["target"]
        expected_transfer = rule["expectedMonthlyTransfer"]
        assert isinstance(source, dict)
        assert isinstance(target, dict)
        assert isinstance(expected_transfer, dict)
        transfer = {
            month: int(expected_transfer.get(month, 0))
            for month in compared_months
        }
        zero_sales = {month: 0 for month in compared_months}
        active_rows.extend([
            {
                "国家": country,
                **source,
                **transfer,
            },
            {
                "国家": country,
                **target,
                **zero_sales,
            },
        ])
        candidate_rows.extend([
            {
                "国家": country,
                **source,
                **zero_sales,
            },
            {
                "国家": country,
                **target,
                **transfer,
            },
        ])
    return pd.DataFrame(active_rows), pd.DataFrame(candidate_rows), rules


def test_historical_sales_stability_applies_exact_confirmed_t5_mapping() -> None:
    active, candidate = _confirmed_t5_reclassification_frames()

    stability = (
        jato_monthly_update_service._single_country_historical_sales_stability(
            country="捷克",
            active_frame=active,
            candidate_frame=candidate,
            active_latest_month="2026 Mar",
            source_upload_sha256=LATEST_WASHED_UPLOAD_SHA256,
        )
    )
    feedback = jato_monthly_update_service._single_country_source_feedback(
        rule_id="SC011",
        country="捷克",
        metrics=stability,
    )

    assert stability["status"] == "confirmed"
    assert stability["reason"] == "confirmed_make_model_reclassification"
    assert stability["countryMismatchCount"] == 0
    assert stability["unconfirmedMakeModelMismatchCount"] == 0
    assert stability["unconfirmedReclassificationCandidates"] == []
    assert stability["confirmedReclassifications"] == [
        {
            "source": {"Make": "FORTHING", "Model": "T5"},
            "target": {"Make": "DFSK", "Model": "T5 EVO"},
            "transferredSales": 51,
            "transferredMonths": [
                "2025 Apr",
                "2025 May",
                "2025 Jun",
                "2025 Jul",
                "2025 Aug",
                "2025 Sep",
                "2025 Nov",
                "2025 Dec",
                "2026 Jan",
            ],
            "monthlyTransfers": [
                {"month": "2025 Apr", "sales": 3},
                {"month": "2025 May", "sales": 3},
                {"month": "2025 Jun", "sales": 8},
                {"month": "2025 Jul", "sales": 4},
                {"month": "2025 Aug", "sales": 4},
                {"month": "2025 Sep", "sales": 6},
                {"month": "2025 Nov", "sales": 3},
                {"month": "2025 Dec", "sales": 19},
                {"month": "2026 Jan", "sales": 1},
            ],
            "confirmationId": "CZ-FORTHING-T5-TO-DFSK-T5-EVO-20260720",
            "approvedBy": "JATO business owner",
            "approvalReference": "user-confirmed-2026-07-20",
            "comparedThrough": "2026 Mar",
            "comparedMonthsSha256": (
                "d9cfcaa2bfd045a14c9ad0663be706bc9234bea64385cf46db11b0fb996e69f7"
            ),
            "sourceUploadSha256": LATEST_WASHED_UPLOAD_SHA256,
        }
    ]
    assert feedback is not None
    assert "车型重分类已完成业务确认" in feedback
    assert "FORTHING/T5→DFSK/T5 EVO（51 台）" in feedback


@pytest.mark.parametrize(
    ("country", "expected_confirmation_count"),
    [("捷克", 13), ("丹麦", 4)],
)
def test_historical_sales_stability_applies_all_latest_washed_mappings(
    country: str,
    expected_confirmation_count: int,
) -> None:
    active, candidate, rules = _confirmed_country_reclassification_frames(country)
    source_keys = {
        (rule["source"]["Make"], rule["source"]["Model"])
        for rule in rules
    }
    target_keys = {
        (rule["target"]["Make"], rule["target"]["Model"])
        for rule in rules
    }
    confirmation_ids = [rule["confirmationId"] for rule in rules]

    stability = (
        jato_monthly_update_service._single_country_historical_sales_stability(
            country=country,
            active_frame=active,
            candidate_frame=candidate,
            active_latest_month="2026 Mar",
            source_upload_sha256=LATEST_WASHED_UPLOAD_SHA256,
        )
    )

    assert len(rules) == expected_confirmation_count
    assert len(source_keys) == expected_confirmation_count
    assert len(target_keys) == expected_confirmation_count
    assert len(set(confirmation_ids)) == expected_confirmation_count
    assert source_keys.isdisjoint(target_keys)
    assert stability["status"] == "confirmed"
    assert stability["reason"] == "confirmed_make_model_reclassification"
    assert stability["unconfirmedMakeModelMismatchCount"] == 0
    assert stability["unconfirmedReclassificationCandidates"] == []
    assert stability["unpairedMakeModels"] == []
    assert [
        item["confirmationId"] for item in stability["confirmedReclassifications"]
    ] == confirmation_ids
    assert all(
        item["sourceUploadSha256"] == LATEST_WASHED_UPLOAD_SHA256
        and item["comparedThrough"] == "2026 Mar"
        and item["comparedMonthsSha256"]
        == (
            "d9cfcaa2bfd045a14c9ad0663be706bc9234bea64385cf46db11b0fb996e69f7"
        )
        for item in stability["confirmedReclassifications"]
    )


def test_historical_sales_stability_requires_full_confirmed_history_window() -> None:
    active, candidate = _confirmed_t5_reclassification_frames()
    active = active.drop(columns=["2023 Jan"])
    candidate = candidate.drop(columns=["2023 Jan"])

    stability = (
        jato_monthly_update_service._single_country_historical_sales_stability(
            country="捷克",
            active_frame=active,
            candidate_frame=candidate,
            active_latest_month="2026 Mar",
            source_upload_sha256=LATEST_WASHED_UPLOAD_SHA256,
        )
    )

    assert stability["status"] == "fail"
    assert stability["reason"] == "unconfirmed_make_model_reclassification"
    assert stability["comparedMonthCount"] == 38
    assert stability["confirmedReclassifications"] == []


def test_historical_sales_stability_requires_exact_confirmed_month_sequence() -> None:
    active, candidate = _confirmed_t5_reclassification_frames()
    active = active.drop(columns=["2023 Jan"])
    candidate = candidate.drop(columns=["2023 Jan"])
    active["2022 Dec"] = 0
    candidate["2022 Dec"] = 0

    stability = (
        jato_monthly_update_service._single_country_historical_sales_stability(
            country="捷克",
            active_frame=active,
            candidate_frame=candidate,
            active_latest_month="2026 Mar",
            source_upload_sha256=LATEST_WASHED_UPLOAD_SHA256,
        )
    )

    assert stability["status"] == "fail"
    assert stability["comparedMonthCount"] == 39
    assert stability["confirmedReclassifications"] == []


def test_historical_sales_stability_binds_confirmation_to_upload_sha() -> None:
    active, candidate = _confirmed_t5_reclassification_frames()

    stability = (
        jato_monthly_update_service._single_country_historical_sales_stability(
            country="捷克",
            active_frame=active,
            candidate_frame=candidate,
            active_latest_month="2026 Mar",
            source_upload_sha256="0" * 64,
        )
    )

    assert stability["status"] == "fail"
    assert stability["reason"] == "unconfirmed_make_model_reclassification"
    assert stability["confirmedReclassifications"] == []


def test_historical_sales_stability_keeps_unlisted_model_remaps_blocking() -> None:
    active, candidate = _confirmed_t5_reclassification_frames()
    active = pd.concat([
        active,
        pd.DataFrame([
            {
                "国家": "捷克",
                "Make": "AUDI",
                "Model": "Q4 E-TRON",
                **{column: int(column == "2025 Nov") for column in active.columns if column[:4].isdigit()},
            },
            {
                "国家": "捷克",
                "Make": "AUDI",
                "Model": "Q5 E-TRON",
                **{column: 0 for column in active.columns if column[:4].isdigit()},
            },
        ]),
    ], ignore_index=True)
    candidate = pd.concat([
        candidate,
        pd.DataFrame([
            {
                "国家": "捷克",
                "Make": "AUDI",
                "Model": "Q4 E-TRON",
                **{column: 0 for column in candidate.columns if column[:4].isdigit()},
            },
            {
                "国家": "捷克",
                "Make": "AUDI",
                "Model": "Q5 E-TRON",
                **{column: int(column == "2025 Nov") for column in candidate.columns if column[:4].isdigit()},
            },
        ]),
    ], ignore_index=True)

    stability = (
        jato_monthly_update_service._single_country_historical_sales_stability(
            country="捷克",
            active_frame=active,
            candidate_frame=candidate,
            active_latest_month="2026 Mar",
            source_upload_sha256=LATEST_WASHED_UPLOAD_SHA256,
        )
    )
    feedback = jato_monthly_update_service._single_country_source_feedback(
        rule_id="SC011",
        country="捷克",
        metrics=stability,
    )

    assert stability["status"] == "fail"
    assert stability["reason"] == "unconfirmed_make_model_reclassification"
    assert len(stability["confirmedReclassifications"]) == 1
    assert stability["unconfirmedMakeModelMismatchCount"] == 2
    assert stability["unconfirmedReclassificationCandidates"] == [
        {
            "source": {"Make": "AUDI", "Model": "Q4 E-TRON"},
            "target": {"Make": "AUDI", "Model": "Q5 E-TRON"},
            "transferredSales": 1,
            "transferredMonths": ["2025 Nov"],
            "monthlyTransfers": [{"month": "2025 Nov", "sales": 1}],
        }
    ]
    assert feedback is not None
    assert "已确认：FORTHING/T5→DFSK/T5 EVO（51 台）" in feedback
    assert "待确认映射：AUDI/Q4 E-TRON→AUDI/Q5 E-TRON（1 台）" in feedback


def test_historical_sales_stability_does_not_fuzzy_match_t5_names() -> None:
    active, candidate = _confirmed_t5_reclassification_frames()
    candidate.loc[candidate["Make"].eq("DFSK"), "Model"] = "T5"

    stability = (
        jato_monthly_update_service._single_country_historical_sales_stability(
            country="捷克",
            active_frame=active,
            candidate_frame=candidate,
            active_latest_month="2026 Mar",
            source_upload_sha256=LATEST_WASHED_UPLOAD_SHA256,
        )
    )

    assert stability["status"] == "fail"
    assert stability["reason"] == "unconfirmed_make_model_reclassification"
    assert stability["confirmedReclassifications"] == []
    assert {"Make": "DFSK", "Model": "T5"} in stability["impactedMakeModels"]
    assert {"Make": "FORTHING", "Model": "T5"} in stability["impactedMakeModels"]


def test_deprecated_static_fields_carry_forward_only_for_consistent_active_values() -> None:
    active = pd.DataFrame(
        {
            "国家": ["捷克", "捷克", "捷克", "捷克", "捷克"],
            "Make": ["SKODA", "SKODA", "SKODA", "SKODA", "SKODA"],
            "Model": ["ENYAQ", "ENYAQ", "ENYAQ", "ELROQ", "ELROQ"],
            "Version name": ["85", "RS", "RS", "60", "60"],
            "Trim level": ["Core", "Sport", "Sport", "Plus", "Plus"],
            "MSRP including delivery charge": [
                50000.0,
                60000.0,
                61000.0,
                45000.0,
                45000.0,
            ],
            "Base price": [48000.0, 58000.0, 59000.0, 43000.0, 43000.0],
        }
    )
    candidate = pd.DataFrame(
        {
            "国家": ["捷克", "捷克", "捷克", "捷克"],
            "Make": ["SKODA", "SKODA", "SKODA", "SKODA"],
            "Model": ["ENYAQ", "ENYAQ", "ELROQ", "ELROQ"],
            "Version name": ["85", "RS", "60", "80"],
            "Trim level": ["Core", "Sport", "Plus", "Core"],
        }
    )

    carried, summary = (
        jato_monthly_update_service._carry_forward_deprecated_static_columns(
            active_frame=active,
            candidate_frame=candidate,
        )
    )

    assert carried.loc[0, "MSRP including delivery charge"] == 50000.0
    assert carried.loc[0, "Base price"] == 48000.0
    assert pd.isna(carried.loc[1, "MSRP including delivery charge"])
    assert carried.loc[2, "MSRP including delivery charge"] == 45000.0
    assert pd.isna(carried.loc[3, "MSRP including delivery charge"])
    assert summary["matchedConfigurationRowCount"] == 2
    assert summary["activeDuplicateKeyRowCount"] == 4
    assert (
        summary["columnResults"]["MSRP including delivery charge"][
            "inheritedRowCount"
        ]
        == 2
    )
    assert (
        summary["columnResults"]["MSRP including delivery charge"][
            "ambiguousActiveKeyCount"
        ]
        == 1
    )


@pytest.mark.parametrize("empty_value", [None, ""])
def test_deprecated_carry_preserves_null_when_upload_supplies_group_value(empty_value) -> None:
    identity = {"国家": "芬兰", "Make": "KIA", "Model": "PICANTO"}
    active = pd.DataFrame([
        {**identity, "Version name": "LX", "MSRP including delivery charge": 0},
        {**identity, "Version name": "OTHER", "MSRP including delivery charge": 25},
    ])
    candidate = pd.DataFrame([
        {**identity, "Version name": "LX", "MSRP including delivery charge": empty_value},
        {**identity, "Version name": " lx ", "MSRP including delivery charge": 0},
        {**identity, "Version name": "OTHER", "MSRP including delivery charge": empty_value},
    ], index=[4, 8, 12])
    original = candidate.copy(deep=True)

    carried, summary = jato_monthly_update_service._carry_forward_deprecated_static_columns(
        active_frame=active, candidate_frame=candidate,
    )

    assert jato_monthly_update_service._series_missing_value_mask(carried["MSRP including delivery charge"]).loc[4]
    assert carried.loc[8, "MSRP including delivery charge"] == 0
    assert carried.loc[12, "MSRP including delivery charge"] == 25
    assert summary["matchedConfigurationRowCount"] == 1
    pd.testing.assert_frame_equal(candidate, original)


def test_single_country_source_feedback_reports_exact_washer_request() -> None:
    schema_feedback = jato_monthly_update_service._single_country_source_feedback(
        rule_id="SC009",
        country="匈牙利",
        metrics={"missingMaterialColumns": ["Seating capacity"]},
    )
    row_delta_feedback = jato_monthly_update_service._single_country_source_feedback(
        rule_id="SC012",
        country="匈牙利",
        metrics={"rowDelta": -358, "historicalSalesStability": {"status": "pass"}},
    )
    deprecated_feedback = jato_monthly_update_service._single_country_source_feedback(
        rule_id="SC014",
        country="匈牙利",
        metrics={
            "missingDeprecatedOptionalColumns": [
                "MSRP including delivery charge"
            ]
        },
    )

    assert schema_feedback is not None
    assert "Seating capacity" in schema_feedback
    assert "不能用 Retail price" in schema_feedback
    assert row_delta_feedback is not None
    assert "减少 358 行" in row_delta_feedback
    assert "历史销量已通过核对" in row_delta_feedback
    assert deprecated_feedback is not None
    assert "无需为本次月更补齐" in deprecated_feedback
    assert "不会用 Retail price" in deprecated_feedback

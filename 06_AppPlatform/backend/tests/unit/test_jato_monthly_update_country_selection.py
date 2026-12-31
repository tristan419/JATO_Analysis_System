import hashlib
import io
import json
from pathlib import Path

import pandas as pd
import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient

from app.api.routes import msrp_monthly_update
from app.core.security import UserContext, get_authenticated_user
from app.services import jato_monthly_update_service as service, swiss_regions


def workbook(countries):
    stream = io.BytesIO()
    pd.DataFrame({
        "国家": countries, "Make": "Example", "2026 Sep": 5, "2026 Oct": 7,
    }).to_excel(stream, sheet_name="Data Export", index=False, engine="openpyxl")
    return stream.getvalue()


def batch(*files):
    header = [[f"{i}.xlsx", len(data)] for i, data in enumerate(files)]
    return json.dumps(header).encode() + b"\n" + b"".join(files)


def test_candidate_previews_files_without_monthly_writes(tmp_path, monkeypatch):
    monkeypatch.setattr(service, "PROJECT_ROOT", tmp_path)
    monkeypatch.setattr(service, "MONTHLY_UPDATE_JOB_ROOT", tmp_path / "jobs")
    monkeypatch.setattr(swiss_regions, "ROOT", swiss_regions.CANDIDATE_ROOT)
    monkeypatch.setenv("APP_RELEASE_ROLE", "candidate")
    monkeypatch.setenv("APP_RELEASE_SLOT", "8001")
    monkeypatch.setenv("APP_JATO_MONTHLY_ENABLED", "false")
    app = FastAPI()
    app.include_router(msrp_monthly_update.swiss_router)
    app.include_router(msrp_monthly_update.router)
    user = UserContext("editor", "test")
    client = TestClient(app)
    countries = ["Switzerland", "Denmark", "Sweden"]
    for country in countries:
        folder = service._active_data_paths()["partition"] / f"国家={country}"
        folder.mkdir(parents=True)
        pd.DataFrame({"国家": [country], "2026 Sep": [5]}).to_parquet(folder / "rows.parquet")
    content = batch(workbook(countries[:2]), workbook(countries[2:]))
    files = {"file": ("2 workbooks.jato-batch", content)}
    url = "/msrp/swiss-regions/preview"
    data = {"scope": "national"}
    assert client.post(url, data=data, files=files).status_code == 401
    app.dependency_overrides[get_authenticated_user] = lambda: user
    assert client.post(url, files=files).status_code == 403
    result = client.post(url, data=data, files=files)
    assert result.status_code == 200, result.text
    assert result.json()["advancedCountries"] == countries
    assert result.json()["countrySources"]["Sweden"] == "1.xlsx"
    assert client.post("/msrp/monthly-update-jobs/from-upload", json={}).status_code == 423
    assert not service.MONTHLY_UPDATE_JOB_ROOT.exists()
    assert not service._active_bundle_lock_path().exists()
    assert client.post(url, data=data, files={"file": ("broken.jato-batch", content[:-1])}).status_code == 422
    user = UserContext("viewer", "test")
    assert client.post(url, data=data, files=files).status_code == 403
    user = UserContext("admin", "test")
    monkeypatch.setenv("APP_RELEASE_SLOT", "8000")
    assert client.post(url, data=data, files=files).status_code == 423


def test_choose_countries_after_resumable_upload(tmp_path: Path, monkeypatch):
    countries = ["Switzerland", "Norway", "Denmark", *[f"Market{n}" for n in range(16)]]
    content = batch(workbook(countries[:10]), workbook(countries[10:]))
    latest = dict.fromkeys(countries, "2026 Sep")
    latest.update(Norway="2026 Oct", Denmark="2026 Nov")
    version = "a" * 64
    monkeypatch.setattr(service, "PROJECT_ROOT", tmp_path)
    monkeypatch.setattr(service, "MONTHLY_UPDATE_JOB_ROOT", tmp_path / "jobs")
    monkeypatch.setattr(service, "_active_dataset_version", lambda: version)
    monkeypatch.setattr(service, "_capture_active_digest_snapshot", lambda _: (countries + ["Other"], latest, version))
    monkeypatch.setattr(service, "_launch_upload_digest_process", lambda _: 4242)
    monkeypatch.setattr(service, "_launch_job_thread", lambda _: None)
    monkeypatch.setattr(service, "_allocate_batch_id", lambda month: f"{month}-r1")
    monkeypatch.setattr(service, "UPLOAD_CHUNK_SIZE_BYTES", 4096)
    upload = service.initiate_jato_monthly_update_upload(
        filename="2 workbooks.jato-batch", size_bytes=len(content), resume_key="selection", triggered_by="test",
    )
    upload_id = upload["uploadId"]
    access = dict(upload_id=upload_id, requested_by="test", requested_role="editor")
    for i, start in enumerate(range(0, len(content), 4096)):
        chunk = content[start:start + 4096]
        service.upload_jato_monthly_update_chunk(
            **access, part_number=i + 1, content=chunk, chunk_sha256=hashlib.sha256(chunk).hexdigest(),
        )
    service.complete_jato_monthly_update_upload(**access)
    attempt = service._load_upload_session(upload_id)["digestAttempt"]
    monkeypatch.setenv("APP_JATO_DIGEST_ATTEMPT_ID", attempt["attemptId"])
    result = service.run_jato_monthly_update_upload_digest(upload_id)
    assert result["status"] == "ready", result["failureDigest"]
    digest = result["ingestDigest"]
    assert len(digest["advancedCountries"]) == 17
    assert digest["unchangedCountries"] == ["Norway"]
    assert digest["regressedCountries"] == ["Denmark"]
    plan = dict.fromkeys(countries, "keep_active")
    plan.update(Norway="use_latest", Denmark="skip", Switzerland="skip")
    for invalid in (None, {}, {**plan, "Denmark": "use_latest"}, {**plan, "Norway": "keep_active"},
                    {**plan, "Other": "skip"}, dict.fromkeys(countries, "skip")):
        with pytest.raises(HTTPException):
            service._selected_country_digest(digest, invalid)
    create = dict(upload_id=upload_id, triggered_by="test")
    job = service.create_jato_monthly_update_job_from_upload(**create, country_plan=plan)
    assert job["countryScope"] == ["Norway", *countries[3:]]
    assert job["ingestDigest"]["dataRowCount"] == 17
    assert service.create_jato_monthly_update_job_from_upload(**create, country_plan=plan)["jobId"] == job["jobId"]
    with pytest.raises(HTTPException):
        service.create_jato_monthly_update_job_from_upload(**create, country_plan={**plan, "Norway": "skip"})

    # Exercise the real bounded XLSX conversion and the selected-country row checks.
    partition = tmp_path / "partitions"
    active = tmp_path / "active.parquet"
    pd.DataFrame({"国家": countries, "Make": "Example", "2026 Sep": 5}).to_parquet(active)
    for country in countries:
        folder = partition / f"国家={country}"
        folder.mkdir(parents=True)
        pd.DataFrame({"国家": [country], "Make": "Example", latest[country]: 5}).to_parquet(folder / "rows.parquet")
    monkeypatch.setattr(service, "_active_data_paths", lambda: {"partition": partition, "parquet": active})
    monkeypatch.setattr(service, "_write_jato_etl_pipeline_status", lambda _: None)
    service._run_job(job["jobId"])
    state = service._load_job_state(job["jobId"])
    assert state["status"] == "success", state["error"]
    assert service._job_review_bundle_path(job["jobId"]).is_file()
    frame = pd.read_parquet(tmp_path / state["artifacts"]["stagingOutputPath"])
    assert list(frame["国家"]) == job["countryScope"]
    assert frame["2026 Oct"].sum() == 17 * 7


def test_single_export_selects_only_requested_countries(tmp_path, monkeypatch):
    countries = ["Switzerland", "Norway", *[f"Market{n}" for n in range(17)]]
    path = tmp_path / "national.xlsx"
    path.write_bytes(workbook(countries))
    monkeypatch.setattr(service, "PROJECT_ROOT", tmp_path)
    monkeypatch.setattr(service, "_capture_active_digest_snapshot", lambda _: (
        countries, dict.fromkeys(countries, "2026 Sep"), "b" * 64,
    ))
    digest = service._build_upload_ingest_digest(
        path=path, file_sha256=service._sha256_hex_for_path(path), size_bytes=path.stat().st_size,
    )
    assert digest["route"] == "full_batch"
    plan = dict.fromkeys(countries, "skip")
    plan.update(Switzerland="keep_active", Norway="keep_active")
    chosen = service._selected_country_digest(digest, plan)
    assert chosen["route"] == "partial_country"
    assert chosen["dataRowCount"] == 2
    output = tmp_path / "selected.parquet"
    service._convert_selected_workbooks(
        path, output, tmp_path / "manifest.json", chosen["countries"], chosen,
        lambda source, dest, _: pd.read_excel(source).to_parquet(dest),
    )
    assert list(pd.read_parquet(output)["国家"]) == ["Switzerland", "Norway"]


def test_missing_history_is_not_padded_as_a_revision(tmp_path):
    path = tmp_path / "two.jato-batch"
    path.write_bytes(batch(workbook(["Switzerland"]), workbook(["Norway"])))
    digest = service._inspect_batch_scope(path)
    digest["activeLatestMonths"] = dict.fromkeys(digest["countries"], "2026-09")

    def convert(source, output, _):
        frame = pd.read_excel(source)
        if frame["国家"].iloc[0] == "Norway":
            frame = frame.drop(columns="2026 Sep")
        frame.to_parquet(output)

    with pytest.raises(ValueError, match="1.xlsx is missing 2026 Sep"):
        service._convert_selected_workbooks(
            path, tmp_path / "out.parquet", tmp_path / "out.json", digest["countries"], digest, convert,
        )


def test_duplicate_country_and_incomplete_batch_are_rejected(tmp_path):
    path = tmp_path / "two.jato-batch"
    data = workbook(["Switzerland"])
    path.write_bytes(batch(data, data))
    with pytest.raises(ValueError, match="Switzerland appears in both"):
        service._inspect_batch_scope(path)
    path.write_bytes(batch(data, data)[:-1])
    with pytest.raises(ValueError, match="Invalid workbook size"):
        service._inspect_batch_scope(path)


def test_all_country_merge_requires_full_selection_and_no_untouched_partitions():
    countries = [f"Market{i}" for i in range(19)]
    version = "a" * 64
    digest = service._selected_country_digest({
        "route": "full_batch", "countries": countries, "activeDatasetVersion": version,
        "countrySources": {c: f"{c}.xlsx" for c in countries},
        "countryRowCounts": dict.fromkeys(countries, 1),
        "countryLatestMonths": dict.fromkeys(countries, "2026-10"),
        "advancedCountries": countries, "regressedCountries": [], "unchangedCountries": [],
    }, dict.fromkeys(countries, "keep_active"))
    check = {"status": "pass", "untouchedPartitionCount": 0}
    payload = {
        "jobType": digest["route"], "countryScope": countries,
        "ingestDigest": digest, "uploadInspection": {"countries": countries},
        "activeBaseFingerprint": version, "reviewApproval": {"activeBaseFingerprint": version},
        "artifacts": {"candidateScope": "full_smart_merge", "untouchedPartitionCheck": check},
    }

    def validate():
        return service._publish_duplicate_scope_contract(
            payload=payload, active_countries=countries, candidate_countries=countries,
            refresh_report={"incremental": {
                "scope": "full_smart_merge", "sourceCandidateScope": digest["candidateScope"],
            }},
        )["status"]

    assert validate() == "pass"
    check["untouchedPartitionCount"] = 1
    assert validate() == "fail"
    check["untouchedPartitionCount"] = 0
    digest["countryPlan"]["Market0"] = "skip"
    assert validate() == "fail"

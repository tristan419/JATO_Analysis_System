from __future__ import annotations

import json
import os

import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient

from app.core import security
from app.main import app
from app.services import jato_monthly_update_service as service

REAL_START_DIGEST = service._start_upload_digest_locked

@pytest.fixture
def activity_root(tmp_path, monkeypatch):
    monkeypatch.setattr(service, "PROJECT_ROOT", tmp_path)
    monkeypatch.setattr(service, "MONTHLY_UPDATE_JOB_ROOT", tmp_path / "jobs")
    monkeypatch.setenv("APP_JATO_MONTHLY_ENABLED", "1")
    for name in ("_launch_job_thread", "_start_upload_digest_locked", "_terminate_digest_worker_with_evidence"):
        monkeypatch.setattr(service, name, lambda *a, **kw: pytest.fail("recheck must not start or stop workers"))
    return tmp_path


def upload(*, status="consumed", receipt=True, attempt_id="attempt-1"):
    upload_id = "jato-upload-recheck"
    attempt = service._new_upload_digest_attempt(upload_id=upload_id, attempt_number=1)
    attempt.update(status="running", supervisorPid=987654321, workerPid=987654322)
    state = {
        "uploadId": upload_id, "filename": "retained.xlsx", "status": status,
        "sizeBytes": 1024, "digestPid": 987654321, "digestWorkerPid": 987654322,
        "digestLaunchedAt": "2026-01-01T00:00:00+00:00", "digestAttempt": attempt,
        "consumedJobId": "jato-update-original" if status == "consumed" else None,
    }
    service._persist_upload_session(state)
    if receipt:
        path = service._upload_digest_attempt_artifact_path(state, "receiptPath")
        service._write_json(path, {
            "uploadId": upload_id,
            "attemptId": attempt["attemptId"] if attempt_id == "attempt-1" else attempt_id,
            "status": "finished", "workerPid": 987654322, "exitCode": 0,
        })
    return state


def test_recheck_reconciles_consumed_receipt_without_deleting_or_restarting(activity_root):
    state = upload()
    files = set(activity_root.rglob("*"))
    result = service.recheck_jato_monthly_update_activity(triggered_by="admin", triggered_role="admin")
    assert result["busy"] is False
    assert result["repairedUploads"] == [state["uploadId"]]
    assert result["uploads"][0]["activity"] == "finished"
    assert result["uploads"][0]["canAbandon"] is False
    persisted = service._load_upload_session(state["uploadId"])
    assert persisted["status"] == "consumed"
    assert persisted["consumedJobId"] == "jato-update-original"
    assert persisted["digestPid"] is None
    assert persisted["digestAttempt"]["status"] == "finished"
    assert files.issubset(set(activity_root.rglob("*")))
    before = service._upload_session_state_path(state["uploadId"]).read_bytes()
    assert service.recheck_jato_monthly_update_activity(triggered_by="admin", triggered_role="admin")["repairedUploads"] == []
    assert service._upload_session_state_path(state["uploadId"]).read_bytes() == before


@pytest.mark.parametrize("lock_kind", ["digest", "state"])
def test_recheck_does_not_fold_receipt_under_held_lock(activity_root, lock_kind):
    state = upload()
    lock = service._upload_digest_lock_path if lock_kind == "digest" else service._upload_state_lock_path
    with service._exclusive_file_lock(lock(state["uploadId"])):
        result = service.recheck_jato_monthly_update_activity(triggered_by="admin", triggered_role="admin")
    assert result["busy"] is not False
    assert result["repairedUploads"] == []
    assert service._load_upload_session(state["uploadId"])["digestPid"] == 987654321


@pytest.mark.parametrize("receipt,attempt_id", [(False, "attempt-1"), (True, "wrong-attempt")])
def test_recheck_cannot_release_without_matching_finished_evidence(activity_root, receipt, attempt_id):
    upload(receipt=receipt, attempt_id=attempt_id)
    result = service.recheck_jato_monthly_update_activity(triggered_by="admin", triggered_role="admin")
    assert result["busy"] is True
    assert result["repairedUploads"] == []
    assert result["uploads"][0]["activity"] == "unknown"
    assert not result["uploads"][0]["canRetry"]


def test_recheck_marks_live_long_parser_suspected_but_never_stops_it(activity_root, monkeypatch):
    upload(status="digesting", receipt=False)
    monkeypatch.setattr(service, "_process_is_digest_worker_for_upload", lambda *a: True)
    result = service.recheck_jato_monthly_update_activity(triggered_by="admin", triggered_role="admin")
    assert result["busy"] is True
    assert result["uploads"][0]["activity"] == "stalled"
    assert result["uploads"][0]["canAbandon"]
    assert not result["uploads"][0]["canRetry"]


@pytest.mark.parametrize("quarantined", [False, True])
def test_recheck_only_offers_retry_for_stopped_retryable_digest(activity_root, quarantined):
    state = upload(status="invalid", receipt=False)
    state.update(digestPid=None, digestWorkerPid=None, failureDigest={
        "code": "DIGEST_WORKER_LOST", "retryable": True, "message": "parser stopped",
    })
    state["digestAttempt"].update(status="running" if quarantined else "finished", supervisorPid=None, workerPid=None)
    service._persist_upload_session(state)
    result = service.recheck_jato_monthly_update_activity(triggered_by="admin", triggered_role="admin")
    assert result["busy"] is quarantined
    assert result["uploads"][0]["canRetry"] is not quarantined
    assert not result["uploads"][0]["canAbandon"]


@pytest.mark.parametrize("bad_payload", ["not json", json.dumps({"status": "future-status"})])
def test_recheck_malformed_state_never_reports_idle(activity_root, bad_payload):
    path = service._upload_session_state_path("jato-upload-corrupt")
    path.parent.mkdir(parents=True)
    path.write_text(bad_payload)
    result = service.recheck_jato_monthly_update_activity(triggered_by="admin", triggered_role="admin")
    assert result["busy"] is None
    assert result["message"]


def test_recheck_does_not_start_queued_job_or_baseline(activity_root):
    service._write_json(service.MONTHLY_UPDATE_JOB_ROOT / "jato-update-queued" / "job_state.json", {"status": "queued"})
    service._write_json(service.MONTHLY_UPDATE_JOB_ROOT / "_maintenance" / "baseline_promotion_state.json", {"status": "queued"})
    result = service.recheck_jato_monthly_update_activity(triggered_by="admin", triggered_role="admin")
    assert result["busy"] is True
    assert result["busyJobs"] == ["jato-update-queued"]
    assert result["baselineStatus"] == "queued"


def test_recheck_respects_maintenance_fence(activity_root):
    state = upload()
    with service._exclusive_file_lock(service._maintenance_coordination_lock_path()):
        with pytest.raises(HTTPException) as exc:
            service.recheck_jato_monthly_update_activity(triggered_by="admin", triggered_role="admin")
    assert exc.value.status_code == 409
    assert service._load_upload_session(state["uploadId"])["digestAttempt"]["status"] == "running"


def test_activity_route_requires_editor_and_enabled_slot(activity_root, monkeypatch):
    monkeypatch.setitem(security.TOKEN_ROLE_MAP, "activity-admin", "admin")
    monkeypatch.setitem(security.TOKEN_ROLE_MAP, "activity-editor", "editor")
    monkeypatch.setitem(security.TOKEN_ROLE_MAP, "activity-viewer", "viewer")
    client = TestClient(app)
    path = "/v1/msrp/monthly-update-maintenance/recheck"
    assert client.post(path, headers={"X-Auth-Token": "activity-viewer"}).status_code == 403
    assert client.post(path, headers={"X-Auth-Token": "activity-editor"}).status_code == 200
    monkeypatch.setenv("APP_JATO_MONTHLY_ENABLED", "0")
    assert client.post(path, headers={"X-Auth-Token": "activity-admin"}).status_code == 423
    monkeypatch.setenv("APP_JATO_MONTHLY_ENABLED", "1")
    result = client.post(path, headers={"X-Auth-Token": "activity-admin", "X-User-Name": "tester"})
    assert result.status_code == 200
    assert result.json()["item"]["busy"] is False


def test_editor_recheck_does_not_expose_or_mutate_other_owners_upload(activity_root):
    state = upload()
    state["owner"] = "other-editor"
    service._persist_upload_session(state)
    before = service._upload_session_state_path(state["uploadId"]).read_bytes()
    result = service.recheck_jato_monthly_update_activity(triggered_by="editor", triggered_role="editor")
    assert result["busy"] is True
    assert result["message"]
    assert result["uploads"] == []
    assert result["repairedUploads"] == []
    assert service._upload_session_state_path(state["uploadId"]).read_bytes() == before


@pytest.mark.parametrize("other", ["job", "corrupt_job", "corrupt_upload", "quarantined", "pending", "ready"])
def test_retry_eligibility_and_admission_both_block_other_work(activity_root, other):
    state = upload(status="invalid", receipt=False)
    state.update(digestPid=None, digestWorkerPid=None, failureDigest={"code": "DIGEST_WORKER_LOST", "retryable": True})
    state["digestAttempt"].update(status="finished", supervisorPid=None, workerPid=None)
    service._persist_upload_session(state)
    if other in {"job", "corrupt_job"}:
        path = service.MONTHLY_UPDATE_JOB_ROOT / "jato-update-other" / "job_state.json"
        service._write_json(path, {"jobId": "jato-update-other", "status": "running"})
    else:
        path = service._upload_session_state_path("jato-upload-other")
        service._write_json(path, {
            "uploadId": "jato-upload-other", "status": "invalid" if other == "quarantined" else other,
            "updatedAt": service._utc_now().isoformat(),
            "digestAttempt": {"status": "running" if other == "quarantined" else "finished"},
        })
    if other.startswith("corrupt_"):
        path.write_text("not-json")
    checked = service.recheck_jato_monthly_update_activity(triggered_by="admin", triggered_role="admin")
    own = next(row for row in checked["uploads"] if row["uploadId"] == state["uploadId"])
    assert not own["canRetry"]
    with pytest.raises(HTTPException) as exc:
        service.retry_jato_monthly_update_upload_digest(upload_id=state["uploadId"], requested_by="admin", requested_role="admin")
    assert exc.value.status_code == 409


def test_finished_receipt_keeps_historical_pid_without_false_busy(activity_root):
    state = upload()
    state["digestPid"] = os.getpid()
    state["digestAttempt"]["supervisorPid"] = os.getpid()
    service._persist_upload_session(state)
    checked = service.recheck_jato_monthly_update_activity(triggered_by="admin", triggered_role="admin")
    assert checked["busy"] is False
    saved = service._load_upload_session(state["uploadId"])
    assert saved["digestPid"] is None
    assert saved["digestAttempt"]["supervisorPid"] == os.getpid()
    assert saved["digestAttempt"]["exit"]["status"] == "finished"
    assert service.recheck_jato_monthly_update_activity(triggered_by="admin", triggered_role="admin")["busy"] is False


@pytest.mark.parametrize("launched", [False, True])
def test_launch_failure_only_finishes_an_attempt_that_never_started(activity_root, monkeypatch, launched):
    state = upload(status="uploading", receipt=False)
    def launch(_upload_id):
        if not launched:
            raise OSError("launch unavailable")
        return 987654321
    def identity(_pid):
        raise OSError("identity unavailable after launch")
    monkeypatch.setattr(service, "_launch_upload_digest_process", launch)
    monkeypatch.setattr(service, "_read_process_identity", identity)
    failed = REAL_START_DIGEST(state)
    assert failed["status"] == "invalid"
    assert failed["digestPid"] == (987654321 if launched else None)
    assert (failed["digestAttempt"]["status"] == "finished") is not launched
    checked = service.recheck_jato_monthly_update_activity(triggered_by="admin", triggered_role="admin")
    assert checked["busy"] is launched


@pytest.mark.parametrize("status", ["pending", "uploading", "ready"])
def test_waiting_upload_is_visible_and_cancel_reopens_retry(activity_root, status):
    failed = upload(status="invalid", receipt=False)
    failed.update(digestPid=None, digestWorkerPid=None, failureDigest={"code": "DIGEST_WORKER_LOST", "retryable": True})
    failed["digestAttempt"].update(status="finished", supervisorPid=None, workerPid=None)
    service._persist_upload_session(failed)
    waiting_id = "jato-upload-waiting"
    waiting = service._prepare_upload_session_state(upload_id=waiting_id, filename="Waiting.xlsx", size_bytes=3, resume_key="waiting", triggered_by="admin")
    waiting["status"] = status
    service._persist_upload_session(waiting)
    checked = service.recheck_jato_monthly_update_activity(triggered_by="admin", triggered_role="admin")
    assert checked["busy"] is False  # Release quiescence and upload admission are distinct.
    assert checked["message"]
    row = next(item for item in checked["uploads"] if item["uploadId"] == waiting_id)
    assert row["activity"] == "waiting"
    assert row["canAbandon"] and not row["canRetry"]
    assert not next(item for item in checked["uploads"] if item["uploadId"] == failed["uploadId"])["canRetry"]
    service.abandon_jato_monthly_update_upload(upload_id=waiting_id, triggered_by="admin", triggered_role="admin")
    checked = service.recheck_jato_monthly_update_activity(triggered_by="admin", triggered_role="admin")
    assert checked["message"] is None
    assert next(item for item in checked["uploads"] if item["uploadId"] == failed["uploadId"])["canRetry"]
    assert service._load_upload_session(waiting_id)["status"] == "abandoned"


def test_other_owners_waiting_upload_is_not_exposed(activity_root):
    state = upload(status="pending", receipt=False)
    state.update(owner="bob", digestPid=None, digestWorkerPid=None, digestAttempt=None)
    service._persist_upload_session(state)
    checked = service.recheck_jato_monthly_update_activity(triggered_by="alice", triggered_role="editor")
    assert checked["busy"] is False
    assert checked["message"] == "其他账号的上传需管理员核验。 Other uploads require an administrator."
    assert checked["uploads"] == []
    with pytest.raises(HTTPException) as exc:
        service.abandon_jato_monthly_update_upload(upload_id=state["uploadId"], triggered_by="alice", triggered_role="editor")
    assert exc.value.status_code == 403

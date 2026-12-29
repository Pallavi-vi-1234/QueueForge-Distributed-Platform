
import uuid
from datetime import datetime, timedelta, timezone
from concurrent.futures import ThreadPoolExecutor

from fastapi.testclient import TestClient

from main import app


client = TestClient(app)


def test_home():
    response = client.get("/")

    assert response.status_code == 200
    assert response.json()["project"] == "QueueForge"
    assert response.json()["status"] == "running"


def test_health():
    response = client.get("/health")

    assert response.status_code == 200
    assert response.json()["status"] == "healthy"


def test_create_job():
    response = client.post(
        "/jobs",
        json={
            "task_name": "process_file",
            "payload": {"filename": "pytest_test.pdf"}
        }
    )

    assert response.status_code == 200

    job = response.json()

    assert job["job_id"]
    assert job["task_name"] == "process_file"
    assert job["status"] == "queued"
    assert job["created_at"]
    assert job["updated_at"]


def test_get_nonexistent_job():
    response = client.get("/jobs/nonexistent-job-id")

    assert response.status_code == 404


def test_stats():
    response = client.get("/stats")

    assert response.status_code == 200

    stats = response.json()

    assert "total" in stats
    assert "queued" in stats
    assert "completed" in stats
    assert "failed" in stats


def test_list_jobs():
    response = client.get("/jobs")

    assert response.status_code == 200

    data = response.json()

    assert "total" in data
    assert "jobs" in data
    assert isinstance(data["jobs"], list)


def test_idempotency():
    key = f"test-{uuid.uuid4()}"

    payload = {
        "task_name": "process_file",
        "payload": {"filename": "idempotency_test.pdf"},
        "idempotency_key": key
    }

    first_response = client.post("/jobs", json=payload)
    second_response = client.post("/jobs", json=payload)

    assert first_response.status_code == 200
    assert second_response.status_code == 200

    first_job = first_response.json()
    second_job = second_response.json()

    assert first_job["job_id"] == second_job["job_id"]


def test_scheduled_job():
    future_time = datetime.now(timezone.utc) + timedelta(minutes=10)

    response = client.post(
        "/jobs",
        json={
            "task_name": "process_file",
            "payload": {"filename": "scheduled_test.pdf"},
            "scheduled_at": future_time.isoformat()
        }
    )

    assert response.status_code == 200

    job = response.json()

    assert job["job_id"]
    assert job["status"] == "scheduled"
    assert job["scheduled_at"]


def test_reject_past_scheduled_job():
    past_time = datetime.now(timezone.utc) - timedelta(minutes=10)

    response = client.post(
        "/jobs",
        json={
            "task_name": "process_file",
            "payload": {"filename": "past_test.pdf"},
            "scheduled_at": past_time.isoformat()
        }
    )

    assert response.status_code == 400


def test_concurrent_idempotency():
    key = f"concurrent-{uuid.uuid4()}"

    payload = {
        "task_name": "process_file",
        "payload": {"filename": "concurrent_test.pdf"},
        "idempotency_key": key
    }

    def submit_job():
        return client.post("/jobs", json=payload)

    with ThreadPoolExecutor(max_workers=10) as executor:
        responses = list(
            executor.map(
                lambda _: submit_job(),
                range(10)
            )
        )

    assert all(
        response.status_code == 200
        for response in responses
    )

    job_ids = {
        response.json()["job_id"]
        for response in responses
    }

    assert len(job_ids) == 1

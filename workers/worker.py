
import json
import time
import logging
from datetime import datetime, timezone

from dotenv import load_dotenv
from upstash_redis import Redis

load_dotenv()
redis = Redis.from_env()

QUEUE_NAME = "queueforge:jobs"
PROCESSING_QUEUE = "queueforge:processing"
DLQ_NAME = "queueforge:dead"
SCHEDULED_QUEUE = "queueforge:scheduled"

MAX_ATTEMPTS = 3

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)


def current_timestamp():
    return datetime.now(timezone.utc).isoformat()


def promote_due_jobs():
    now = datetime.now(timezone.utc).timestamp()

    due_jobs = redis.zrange(
        SCHEDULED_QUEUE,
        0,
        now,
        sortby="BYSCORE"
    )

    for job_id in due_jobs:
        job_key = f"queueforge:job:{job_id}"
        job_data = redis.get(job_key)

        if not job_data:
            redis.zrem(SCHEDULED_QUEUE, job_id)
            logging.warning("Scheduled job %s was not found", job_id)
            continue

        job = json.loads(job_data)

        job["status"] = "queued"
        job["updated_at"] = current_timestamp()

        redis.set(job_key, json.dumps(job))

        redis.zrem(SCHEDULED_QUEUE, job_id)
        redis.lpush(QUEUE_NAME, job_id)

        logging.info("Scheduled job is now ready: %s", job_id)


def execute_job(job):
    task_name = job["task_name"]
    payload = job["payload"]

    if task_name == "process_file":
        filename = payload.get("filename")

        if not filename:
            raise ValueError("Filename is required")

        return {
            "message": "File processing demo completed",
            "filename": filename
        }

    raise ValueError(f"Unsupported task: {task_name}")


def recover_processing_jobs():
    processing_jobs = redis.lrange(
        PROCESSING_QUEUE, 0, -1
    )

    for job_id in processing_jobs:
        job_key = f"queueforge:job:{job_id}"
        job_data = redis.get(job_key)

        if not job_data:
            redis.lrem(PROCESSING_QUEUE, 1, job_id)
            continue

        job = json.loads(job_data)

        if job.get("status") == "processing":
            job["status"] = "queued"
            job["updated_at"] = current_timestamp()

            redis.set(job_key, json.dumps(job))
            redis.lpush(QUEUE_NAME, job_id)

            logging.warning(
                "Recovered unfinished job: %s", job_id
            )

        redis.lrem(PROCESSING_QUEUE, 1, job_id)


def process_next_job():
    job_id = redis.rpoplpush(
        QUEUE_NAME, PROCESSING_QUEUE
    )

    if not job_id:
        return False

    job_key = f"queueforge:job:{job_id}"
    job_data = redis.get(job_key)

    if not job_data:
        redis.lrem(PROCESSING_QUEUE, 1, job_id)
        logging.warning("Job %s was not found", job_id)
        return True

    job = json.loads(job_data)

    if job.get("status") != "queued":
        redis.lrem(PROCESSING_QUEUE, 1, job_id)
        logging.info("Skipping already handled job: %s", job_id)
        return True

    job["attempts"] = job.get("attempts", 0) + 1

    try:
        timestamp = current_timestamp()

        job["status"] = "processing"
        job.setdefault("started_at", timestamp)
        job["last_started_at"] = timestamp
        job["updated_at"] = timestamp

        redis.set(job_key, json.dumps(job))

        logging.info(
            "Processing job %s (attempt %s/%s)",
            job_id,
            job["attempts"],
            MAX_ATTEMPTS
        )

        result = execute_job(job)

        timestamp = current_timestamp()

        job["status"] = "completed"
        job["result"] = result
        job["completed_at"] = timestamp
        job["updated_at"] = timestamp
        job.pop("error", None)
        job.pop("failed_at", None)

        redis.set(job_key, json.dumps(job))

        redis.lrem(PROCESSING_QUEUE, 1, job_id)

        logging.info("Job completed: %s", job_id)

    except Exception as error:
        timestamp = current_timestamp()

        job["error"] = str(error)
        job["updated_at"] = timestamp

        if job["attempts"] < MAX_ATTEMPTS:
            job["status"] = "queued"

            redis.set(job_key, json.dumps(job))
            redis.lpush(QUEUE_NAME, job_id)
            redis.lrem(PROCESSING_QUEUE, 1, job_id)

            logging.warning(
                "Job %s failed. Retrying.",
                job_id
            )

        else:
            job["status"] = "failed"
            job["dead_letter"] = True
            job["failed_at"] = timestamp

            redis.set(job_key, json.dumps(job))
            redis.lpush(DLQ_NAME, job_id)
            redis.lrem(PROCESSING_QUEUE, 1, job_id)

            logging.error(
                "Job %s permanently failed after %s attempts. "
                "Moved to Dead Letter Queue.",
                job_id,
                MAX_ATTEMPTS
            )

    return True


def start_worker():
    logging.info("QueueForge worker started")

    try:
        recover_processing_jobs()
        logging.info("Processing queue recovery completed")
    except Exception:
        logging.exception("Could not recover processing jobs")
        raise

    while True:
        try:
            promote_due_jobs()
            job_found = process_next_job()

            if not job_found:
                time.sleep(2)

        except Exception:
            logging.exception("Worker encountered an error")
            time.sleep(5)


if __name__ == "__main__":
    start_worker()

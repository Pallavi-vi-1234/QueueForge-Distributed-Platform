
import os
import json
from uuid import uuid4
from datetime import datetime, timezone

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field
from dotenv import load_dotenv
from upstash_redis import Redis


# --------------------------------------------------
# CONFIGURATION
# --------------------------------------------------

load_dotenv()

redis_url = os.getenv("UPSTASH_REDIS_REST_URL")
redis_token = os.getenv("UPSTASH_REDIS_REST_TOKEN")

if not redis_url or not redis_token:
    raise RuntimeError("Redis credentials are missing from .env")

redis = Redis.from_env()

QUEUE_NAME = "queueforge:jobs"
SCHEDULED_QUEUE = "queueforge:scheduled"


# --------------------------------------------------
# ATOMIC JOB CREATION LUA SCRIPT
# --------------------------------------------------

CREATE_JOB_SCRIPT = """
local use_idempotency = ARGV[5]

-- Check existing idempotency mapping.
if use_idempotency == "1" then
    local existing_job_id = redis.call("GET", KEYS[1])

    if existing_job_id then
        local existing_job = redis.call(
            "GET",
            "queueforge:job:" .. existing_job_id
        )

        if existing_job then
            return existing_job
        end

        -- Remove stale mapping.
        redis.call("DEL", KEYS[1])
    end
end

-- Store job data.
redis.call("SET", KEYS[2], ARGV[2])

-- Enqueue or schedule the job.
if ARGV[3] == "scheduled" then
    redis.call(
        "ZADD",
        KEYS[4],
        tonumber(ARGV[4]),
        ARGV[1]
    )
else
    redis.call("LPUSH", KEYS[3], ARGV[1])
end

-- Store idempotency mapping.
if use_idempotency == "1" then
    redis.call("SET", KEYS[1], ARGV[1])
end

return ARGV[2]
"""


# --------------------------------------------------
# FASTAPI APPLICATION
# --------------------------------------------------

app = FastAPI(
    title="QueueForge",
    description="A distributed job processing platform",
    version="1.0.0"
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://localhost:5173",
        "https://queueforge-distributed-platform-1.onrender.com"
    ],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# --------------------------------------------------
# HELPERS
# --------------------------------------------------

def current_timestamp():
    return datetime.now(timezone.utc).isoformat()


# --------------------------------------------------
# REQUEST MODEL
# --------------------------------------------------

class JobRequest(BaseModel):
    task_name: str
    payload: dict = Field(default_factory=dict)
    scheduled_at: datetime | None = None
    idempotency_key: str | None = None


# --------------------------------------------------
# HOME AND HEALTH
# --------------------------------------------------

@app.get("/")
def home():
    return {
        "project": "QueueForge",
        "message": "Distributed Job Processing Platform",
        "status": "running"
    }


@app.get("/health")
def health_check():
    return {"status": "healthy"}


# --------------------------------------------------
# ATOMIC JOB CREATION
# --------------------------------------------------

@app.post("/jobs")
def create_job(request: JobRequest):

    # Validate scheduled time.
    scheduled_timestamp = 0

    if request.scheduled_at:
        scheduled_time = request.scheduled_at

        if scheduled_time.tzinfo is None:
            raise HTTPException(
                status_code=400,
                detail="scheduled_at must include a timezone"
            )

        scheduled_timestamp = scheduled_time.timestamp()

        if scheduled_timestamp <= datetime.now(timezone.utc).timestamp():
            raise HTTPException(
                status_code=400,
                detail="scheduled_at must be in the future"
            )

    # Generate job.
    job_id = str(uuid4())
    timestamp = current_timestamp()

    job = {
        "job_id": job_id,
        "task_name": request.task_name,
        "payload": request.payload,
        "status": "queued",
        "created_at": timestamp,
        "updated_at": timestamp
    }

    if request.scheduled_at:
        job["status"] = "scheduled"
        job["scheduled_at"] = request.scheduled_at.isoformat()

    job_json = json.dumps(job)

    # Redis keys.
    idempotency_key = (
        f"queueforge:idempotency:{request.idempotency_key}"
        if request.idempotency_key
        else "queueforge:idempotency:no-key"
    )

    job_key = f"queueforge:job:{job_id}"

    # Execute atomic Redis operation.
    result = redis.eval(
        CREATE_JOB_SCRIPT,
        keys=[
            idempotency_key,
            job_key,
            QUEUE_NAME,
            SCHEDULED_QUEUE
        ],
        args=[
            job_id,
            job_json,
            job["status"],
            str(scheduled_timestamp),
            "1" if request.idempotency_key else "0"
        ]
    )

    return json.loads(result)


# --------------------------------------------------
# GET JOB DETAILS
# --------------------------------------------------

@app.get("/jobs/{job_id}")
def get_job(job_id: str):

    job_data = redis.get(f"queueforge:job:{job_id}")

    if job_data is None:
        raise HTTPException(
            status_code=404,
            detail="Job not found"
        )

    return json.loads(job_data)


# --------------------------------------------------
# JOB STATISTICS
# --------------------------------------------------

@app.get("/stats")
def get_stats():

    job_keys = redis.keys("queueforge:job:*")

    stats = {
        "total": 0,
        "queued": 0,
        "scheduled": 0,
        "processing": 0,
        "completed": 0,
        "failed": 0
    }

    for key in job_keys:
        job_data = redis.get(key)

        if job_data:
            job = json.loads(job_data)
            status = job.get("status")

            stats["total"] += 1

            if status in stats:
                stats[status] += 1

    return stats


# --------------------------------------------------
# LIST RECENT JOBS
# --------------------------------------------------

@app.get("/jobs")
def list_jobs():

    job_keys = redis.keys("queueforge:job:*")

    jobs = []

    for key in job_keys:
        job_data = redis.get(key)

        if job_data:
            job = json.loads(job_data)
            jobs.append(job)

    jobs.sort(
        key=lambda job: job.get("created_at", ""),
        reverse=True
    )

    return {
        "total": len(jobs),
        "jobs": jobs[:10]
    }

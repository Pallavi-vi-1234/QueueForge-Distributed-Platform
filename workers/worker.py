
import json
import time
import uuid
import logging
import signal
from datetime import datetime, timezone

from dotenv import load_dotenv
from upstash_redis import Redis

load_dotenv()
redis = Redis.from_env()

QUEUE_NAME = "queueforge:jobs"
PROCESSING_QUEUE = "queueforge:processing"
DLQ_NAME = "queueforge:dead"
SCHEDULED_QUEUE = "queueforge:scheduled"
LEASES_QUEUE = "queueforge:leases"

MAX_ATTEMPTS = 3
LEASE_SECONDS = 300

shutdown_requested = False

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)


def handle_shutdown(signum, frame):
    global shutdown_requested
    shutdown_requested = True
    logging.info("Shutdown signal received. Stopping worker...")


def current_timestamp():
    return datetime.now(timezone.utc).isoformat()


def redis_eval(script, keys=None, args=None):
    return redis.eval(
        script,
        keys=keys or [],
        args=args or []
    )


PROMOTE_SCRIPT = """
local jobs = redis.call(
    'ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, 1
)

if #jobs == 0 then
    return nil
end

local job_id = jobs[1]
redis.call('ZREM', KEYS[1], job_id)

local job_key = 'queueforge:job:' .. job_id
local data = redis.call('GET', job_key)

if not data then
    return job_id
end

local job = cjson.decode(data)

if job['status'] == 'scheduled' then
    job['status'] = 'queued'
    job['updated_at'] = ARGV[2]

    redis.call('SET', job_key, cjson.encode(job))
    redis.call('LPUSH', KEYS[2], job_id)
end

return job_id
"""


def promote_due_jobs():
    while not shutdown_requested:
        result = redis_eval(
            PROMOTE_SCRIPT,
            keys=[SCHEDULED_QUEUE, QUEUE_NAME],
            args=[
                str(datetime.now(timezone.utc).timestamp()),
                current_timestamp()
            ]
        )

        if not result:
            break

        logging.info("Checked scheduled job: %s", result)


CLAIM_SCRIPT = """
local job_id = redis.call('RPOPLPUSH', KEYS[1], KEYS[2])

if not job_id then
    return nil
end

local job_key = 'queueforge:job:' .. job_id
local data = redis.call('GET', job_key)

if not data then
    redis.call('LREM', KEYS[2], 1, job_id)
    return nil
end

local job = cjson.decode(data)

if job['status'] ~= 'queued' then
    redis.call('LREM', KEYS[2], 1, job_id)
    return nil
end

local timestamp = ARGV[1]
local token = ARGV[2]
local lease_until = tonumber(ARGV[3])

job['attempts'] = (job['attempts'] or 0) + 1
job['status'] = 'processing'
job['started_at'] = job['started_at'] or timestamp
job['last_started_at'] = timestamp
job['updated_at'] = timestamp
job['worker_token'] = token
job['lease_expires_at'] = lease_until

local updated = cjson.encode(job)

redis.call('SET', job_key, updated)
redis.call('ZADD', KEYS[3], lease_until, job_id)

return {job_id, updated}
"""


COMPLETE_SCRIPT = """
local job_key = 'queueforge:job:' .. ARGV[1]
local data = redis.call('GET', job_key)

if not data then
    return 0
end

local job = cjson.decode(data)

if job['worker_token'] ~= ARGV[2] then
    return 0
end

job['status'] = 'completed'
job['result'] = cjson.decode(ARGV[3])
job['completed_at'] = ARGV[4]
job['updated_at'] = ARGV[4]
job['worker_token'] = nil
job['lease_expires_at'] = nil
job['error'] = nil
job['failed_at'] = nil

redis.call('SET', job_key, cjson.encode(job))
redis.call('LREM', KEYS[1], 1, ARGV[1])
redis.call('ZREM', KEYS[2], ARGV[1])

return 1
"""


FAIL_SCRIPT = """
local job_key = 'queueforge:job:' .. ARGV[1]
local data = redis.call('GET', job_key)

if not data then
    return 0
end

local job = cjson.decode(data)

if job['worker_token'] ~= ARGV[2] then
    return 0
end

job['error'] = ARGV[3]
job['updated_at'] = ARGV[4]
job['worker_token'] = nil
job['lease_expires_at'] = nil

redis.call('LREM', KEYS[1], 1, ARGV[1])
redis.call('ZREM', KEYS[3], ARGV[1])

if job['attempts'] < tonumber(ARGV[5]) then
    job['status'] = 'queued'
    redis.call('SET', job_key, cjson.encode(job))
    redis.call('LPUSH', KEYS[2], ARGV[1])
    return 1
end

job['status'] = 'failed'
job['dead_letter'] = true
job['failed_at'] = ARGV[4]

redis.call('SET', job_key, cjson.encode(job))
redis.call('LPUSH', KEYS[4], ARGV[1])

return 2
"""


RECOVER_SCRIPT = """
local expired = redis.call(
    'ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1]
)

local recovered = 0
local dead_lettered = 0

for _, job_id in ipairs(expired) do
    local job_key = 'queueforge:job:' .. job_id
    local data = redis.call('GET', job_key)

    if data then
        local job = cjson.decode(data)

        if job['status'] == 'processing' then
            job['worker_token'] = nil
            job['lease_expires_at'] = nil
            job['updated_at'] = ARGV[2]

            local attempts = tonumber(job['attempts'] or 0)
            local max_attempts = tonumber(ARGV[3])

            if attempts < max_attempts then
                job['status'] = 'queued'

                redis.call('SET', job_key, cjson.encode(job))
                redis.call('LREM', KEYS[2], 1, job_id)
                redis.call('LPUSH', KEYS[3], job_id)

                recovered = recovered + 1
            else
                job['status'] = 'failed'
                job['dead_letter'] = true
                job['failed_at'] = ARGV[2]
                job['error'] = 'Worker lease expired; maximum attempts reached'

                redis.call('SET', job_key, cjson.encode(job))
                redis.call('LREM', KEYS[2], 1, job_id)
                redis.call('LPUSH', KEYS[4], job_id)

                dead_lettered = dead_lettered + 1
            end
        else
            redis.call('LREM', KEYS[2], 1, job_id)
        end
    else
        redis.call('LREM', KEYS[2], 1, job_id)
    end

    redis.call('ZREM', KEYS[1], job_id)
end

return {recovered, dead_lettered}
"""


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


def recover_expired_jobs():
    now = datetime.now(timezone.utc).timestamp()

    result = redis_eval(
        RECOVER_SCRIPT,
        keys=[
            LEASES_QUEUE,
            PROCESSING_QUEUE,
            QUEUE_NAME,
            DLQ_NAME
        ],
        args=[
            str(now),
            current_timestamp(),
            str(MAX_ATTEMPTS)
        ]
    )

    recovered = int(result[0])
    dead_lettered = int(result[1])

    if recovered:
        logging.warning(
            "Recovered %s expired job(s)",
            recovered
        )

    if dead_lettered:
        logging.error(
            "Moved %s exhausted job(s) to DLQ",
            dead_lettered
        )


def process_next_job():
    worker_token = str(uuid.uuid4())
    timestamp = current_timestamp()

    lease_until = (
        datetime.now(timezone.utc).timestamp() + LEASE_SECONDS
    )

    claimed = redis_eval(
        CLAIM_SCRIPT,
        keys=[
            QUEUE_NAME,
            PROCESSING_QUEUE,
            LEASES_QUEUE
        ],
        args=[
            timestamp,
            worker_token,
            str(lease_until)
        ]
    )

    if not claimed:
        return False

    job_id = claimed[0]
    job = json.loads(claimed[1])

    logging.info(
        "Processing job %s (attempt %s/%s)",
        job_id,
        job["attempts"],
        MAX_ATTEMPTS
    )

    try:
        result = execute_job(job)

        completed = redis_eval(
            COMPLETE_SCRIPT,
            keys=[PROCESSING_QUEUE, LEASES_QUEUE],
            args=[
                job_id,
                worker_token,
                json.dumps(result),
                current_timestamp()
            ]
        )

        if completed == 1:
            logging.info("Job completed: %s", job_id)
        else:
            logging.warning(
                "Job %s completion rejected: ownership changed",
                job_id
            )

    except Exception as error:
        outcome = redis_eval(
            FAIL_SCRIPT,
            keys=[
                PROCESSING_QUEUE,
                QUEUE_NAME,
                LEASES_QUEUE,
                DLQ_NAME
            ],
            args=[
                job_id,
                worker_token,
                str(error),
                current_timestamp(),
                str(MAX_ATTEMPTS)
            ]
        )

        if outcome == 1:
            logging.warning("Job %s failed. Retrying.", job_id)
        elif outcome == 2:
            logging.error(
                "Job %s permanently failed. Moved to DLQ.",
                job_id
            )
        else:
            logging.warning(
                "Job %s failure update rejected: ownership changed",
                job_id
            )

    return True


def start_worker():
    global shutdown_requested

    signal.signal(signal.SIGINT, handle_shutdown)
    signal.signal(signal.SIGTERM, handle_shutdown)

    logging.info("QueueForge reliable worker started")

    try:
        recover_expired_jobs()

        while not shutdown_requested:
            try:
                promote_due_jobs()

                if shutdown_requested:
                    break

                recover_expired_jobs()

                if shutdown_requested:
                    break

                job_found = process_next_job()

                if not job_found and not shutdown_requested:
                    time.sleep(2)

            except Exception:
                logging.exception("Worker encountered an error")

                if not shutdown_requested:
                    time.sleep(5)

    finally:
        logging.info("QueueForge worker stopped gracefully")


if __name__ == "__main__":
    start_worker()

# QueueForge – Distributed Job Processing Platform

A distributed background job processing platform built with **FastAPI, Redis, Python Workers, and React**.

[![API](https://img.shields.io/badge/API-Live-success)](https://queueforge-distributed-platform.onrender.com/health)
[![Dashboard](https://img.shields.io/badge/Dashboard-Live-blue)](https://queueforge-distributed-platform-1.onrender.com/)
[![Tests](https://img.shields.io/badge/Tests-12%20Passed-brightgreen)](#testing)

## Live Demo

- **Dashboard:** https://queueforge-distributed-platform-1.onrender.com/
- **API:** https://queueforge-distributed-platform.onrender.com/
- **API Documentation:** https://queueforge-distributed-platform.onrender.com/docs
- **Health Check:** https://queueforge-distributed-platform.onrender.com/health

## Overview

QueueForge is a backend-focused distributed job processing system designed to demonstrate asynchronous task execution, queue management, and worker reliability.

Users can submit background jobs through a REST API or React dashboard. Jobs are stored in Redis and processed independently by Python workers.

The platform supports scheduled execution, automatic retries, idempotency, dead-letter handling, and recovery of expired worker leases.

## Features

### Job Management
- REST API built with FastAPI.
- Redis-backed job queue using Upstash Redis.
- Background job execution through independent workers.
- Job status tracking and statistics.
- Idempotency key support.
- Scheduled job execution.

### Reliability
- Automatic retry mechanism with configurable attempt limits.
- Dead Letter Queue (DLQ) for permanently failed jobs.
- Lease-based job processing.
- Recovery of expired processing jobs.
- Ownership-token checks during job completion.
- Graceful worker shutdown.

### Dashboard
- React-based job management interface.
- Submit new background jobs.
- Check individual job status.
- Monitor queued, processing, completed, failed, and scheduled jobs.
- Automatic statistics refresh.

## Architecture

```mermaid
flowchart TD
    A[User] --> B[React Dashboard]
    B --> C[FastAPI REST API]
    C --> D[(Upstash Redis)]
    D --> E[Python Background Worker]
    E --> F[Job Execution]
    F --> G[Update Job Status]
    G --> D
    E --> H[Retry Mechanism]
    H --> D
    E --> I[Dead Letter Queue]
    I --> D
    D --> B
```

### Job Processing Workflow

1. A user submits a job through the dashboard or REST API.
2. FastAPI validates the request and stores job information in Redis.
3. The job is placed in the Redis queue.
4. A background worker claims and processes the job.
5. Successful jobs are marked as completed.
6. Failed jobs are retried according to the configured attempt limit.
7. Jobs that exhaust their attempts are moved to the Dead Letter Queue.
8. The dashboard displays updated job statistics and execution status.

## Technology Stack

| Component | Technology |
|---|---|
| Backend | Python, FastAPI |
| Queue | Redis, Upstash Redis |
| Worker | Python |
| Frontend | React, JavaScript, Vite |
| API Testing | Pytest, FastAPI TestClient |
| Deployment | Render |
| Version Control | Git, GitHub |

## Project Structure

```text
QueueForge/
│
├── dashboard/          # React frontend
├── tests/
│   ├── test_main.py    # API tests
│   └── test_worker.py  # Worker tests
│
├── workers/
│   └── worker.py       # Background worker
│
├── main.py             # FastAPI application
├── requirements.txt
├── .gitignore
└── README.md
```

## Run Locally

### 1. Clone the repository

```bash
git clone https://github.com/Pallavi-vi-1234/QueueForge-Distributed-Platform.git

cd QueueForge-Distributed-Platform
```

### 2. Create and activate a virtual environment

```bash
python -m venv .venv
```

Windows:

```bash
.venv\Scripts\activate
```

### 3. Install dependencies

```bash
pip install -r requirements.txt
```

### 4. Configure environment variables

Create a `.env` file in the project root:

```env
UPSTASH_REDIS_REST_URL=your_redis_rest_url
UPSTASH_REDIS_REST_TOKEN=your_redis_rest_token
```

Use your own Upstash Redis credentials. Never commit the `.env` file.

### 5. Start the API

```bash
uvicorn main:app --reload
```

API documentation:

http://127.0.0.1:8000/docs

### 6. Start the background worker

Open another terminal, activate the virtual environment, and run:

```bash
python workers/worker.py
```

Keep the worker running to process queued jobs.

### 7. Start the dashboard

Open another terminal:

```bash
cd dashboard
npm install
npm run dev
```

Open the local URL displayed by Vite.

## Testing

Run the automated test suite:

```bash
python -m pytest -v
```

**Latest verified test results:**

- API tests: 9 passed
- Worker tests: 3 passed
- Total: **12 passed**

The tests cover API operations, job creation, idempotency, scheduling, validation, and worker task execution.

## Deployment

The project uses:

- **Render:** FastAPI API and React static dashboard.
- **Upstash:** Managed Redis database.
- **GitHub:** Source code and version control.

The current free deployment runs the API and dashboard in the cloud. The background worker is run locally because a continuously running Render background worker requires a paid service plan.

## Future Improvements

- Distributed worker deployment.
- Worker heartbeat and lease renewal.
- More comprehensive integration tests.
- Advanced monitoring and observability.
- Support for additional job types.
- Authentication and role-based access control.

## Author

**Pallavi Mali**

B.E. – Artificial Intelligence and Machine Learning

GitHub: https://github.com/Pallavi-vi-1234

---

**QueueForge** – Building reliable background job processing systems with Python, Redis, and React.

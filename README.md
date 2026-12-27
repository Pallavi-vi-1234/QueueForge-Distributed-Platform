# QueueForge

A Distributed Job Processing Platform built with FastAPI, Redis, and React.

## Overview

QueueForge is a backend-focused project that demonstrates asynchronous job processing using a Redis-backed queue and independent background workers.

It provides a dashboard to submit jobs and monitor their execution status.

## Features

- REST API built with FastAPI
- Redis-backed job queue using Upstash Redis
- Independent background worker
- Automatic retry mechanism
- Dead Letter Queue (DLQ) for repeatedly failed jobs
- Scheduled job execution
- Idempotency key support
- Job status tracking and statistics
- React dashboard with automatic refresh
- API tests using pytest

## Tech Stack

**Backend:** Python, FastAPI

**Queue and Storage:** Redis, Upstash Redis

**Frontend:** React, JavaScript, Vite

**Testing:** Pytest, FastAPI TestClient

## Architecture

1. A client submits a job through the FastAPI application.
2. The API stores job information and adds the job to the Redis queue.
3. A background worker retrieves and processes queued jobs.
4. Failed jobs are retried up to a configured limit.
5. Jobs that exceed the retry limit are moved to the Dead Letter Queue.
6. The React dashboard displays job statistics and execution status.

## Run Locally

### 1. Clone the repository

```bash
git clone https://github.com/Pallavi-vi-1234/QueueForge-Distributed-Platform.git
cd QueueForge-Distributed-Platform
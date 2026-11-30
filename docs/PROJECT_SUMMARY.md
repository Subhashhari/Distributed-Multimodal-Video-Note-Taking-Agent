# Distributed Multimodal Video Note-Taking Agent: One-Page Summary

**One line:** A Chrome extension plus a distributed, fault-tolerant backend that turns any YouTube video (up to
20 min) into a Notion page of study notes. The page has real frames of the key slides and diagrams, each with
an AI caption.

## Problem statement (Cloud Computing course, Project 2)

Build an asynchronous system, driven only from a browser extension, that turns a YouTube video into
structured Notion notes:

- summary text, plus real video frames of the important visuals with LLM-written captions;
- four separate components: extension, API gateway, message broker, and a pool of 2 or more workers;
- every external API's rate limit must be respected.

**Hard requirements:**

- Survive, live, four failure modes:
  1. HTTP 429s from the LLM, YouTube or Notion (retry with backoff, never show an error);
  2. a worker SIGKILLed mid-job (no lost job, no duplicate Notion page);
  3. some or all frames failing (publish anyway, marked "with warnings");
  4. jobs that keep failing (bounded retries, then a dead-letter queue).
- Reject videos over 20 minutes.
- Use only real frames, never generated ones.

**Graded on:** user experience, end-to-end latency, a burst of jobs with zero LLM 429s, crash recovery, and
an LLM-judged check of the length and real-frames constraints.

## What we built

- **Chrome extension (Manifest V3, no build step):**
  - injects a *Take Notes* button into YouTube's player and survives in-app navigation;
  - one-time Notion OAuth;
  - a popup showing live progress in plain English, with a *View in Notion* link.
- **API gateway (FastAPI):**
  - validates and enqueues jobs and returns 202 immediately;
  - status and results endpoints (404 for unknown jobs, 409 until a job finishes) and a health check;
  - admin endpoints to inspect and replay the dead-letter queue and to inject faults.
- **Four-stage worker pipeline**, run by scalable worker containers that can each do any stage. One queue message
  per stage:
  1. **Transcribe:** YouTube captions, with local Whisper speech-to-text as a fallback when YouTube blocks them.
  2. **Summarize:** a chunked map-reduce over the transcript with an LLM and structured JSON output.
  3. **Extract frames:** ffmpeg seeks straight to each flagged timestamp in the stream, then one batched vision
     call checks every frame and captions it from the pixels.
  4. **Publish:** builds the Notion page with uploaded images.
- **Reliability design:**
  - each stage's message is acked only after its output is saved and the next stage's message is
    broker-confirmed;
  - idempotent stages plus a compare-and-set state machine in PostgreSQL, so crashes never redo finished work;
  - a dedup marker on Notion pages, so a retry reuses the page instead of creating a duplicate;
  - separate retry budgets for rate limits (6 retries) and real errors (5 attempts), with exponential backoff
    (10/30/90 s) through RabbitMQ TTL queues and a dead-letter queue.
- **Global rate limiting:**
  - a Redis sliding-window limiter (atomic Lua script) shared by all workers caps LLM requests/min, tokens/min,
    requests/day and calls in flight at about 80% of the free tier;
  - when the budget is full, work waits in a delay queue instead of calling the API, so 429s are prevented
    rather than handled.
- **Observability and demo tooling:**
  - Prometheus metrics and a Grafana dashboard (queue depth, 429s, retries, stage latency);
  - a per-job audit log of every transition;
  - a fault-injection API and a one-command demo script for every failure scenario.
- **Results:**
  - **Crash recovery:** a SIGKILLed worker's job resumed on another worker in about 1 s, with exactly one Notion
    page.
  - **Burst:** a 12-job burst drained evenly across workers.
  - **Real video:** an 18-minute video ran through transcript, notes and frames with real Gemini and Whisper.
  - **LLM accuracy:** fixed timestamp misreads by giving the model plain seconds and auto-repairing MM:SS digits;
    fixed vision captions that copied the transcript by hiding the predicted caption from the vision model.
  - **Tests:** 109 Python tests (unit, API contract, integration) and 7 extension tests.

## What we used

| Area | Technologies |
|---|---|
| Backend | Python 3.12, FastAPI, asyncio, Pydantic, SQLAlchemy 2 (async), asyncpg |
| Messaging and state | RabbitMQ 4 (quorum queues, dead-letter exchanges, TTL retry queues, publisher confirms), PostgreSQL 16, Redis 7 (Lua scripting) |
| AI / media | Google Gemini API (free tier, structured JSON output, vision), faster-whisper (local speech-to-text), yt-dlp, youtube-transcript-api, ffmpeg; pluggable providers (Ollama, OpenAI-compatible) |
| Integrations | Notion API (OAuth 2.0, File Upload API), Chrome Extensions Manifest V3 (content script, service worker, `chrome.identity`) |
| DevOps | Docker, Docker Compose (scalable services, health checks, profiles), multi-arch images (x86 and Apple Silicon), Prometheus, Grafana |
| Quality | pytest (asyncio, fakes for every external API), Node test runner, Ruff, Git/GitHub |

## Resume bullets (pick 3–4)

- Built a **distributed video-to-notes pipeline** (Chrome extension → FastAPI → RabbitMQ → Python worker pool →
  Notion). It turns YouTube videos into structured study notes with real, AI-captioned video frames.
- Designed **at-least-once processing with idempotent stages**: acks only after a durable commit, a
  compare-and-set state machine in PostgreSQL, and Notion page dedup. A worker killed mid-job is recovered in
  about 1 s with **no lost or duplicate output**.
- Implemented a **cluster-wide rate limiter** in Redis (atomic Lua sliding windows for requests, tokens and daily
  quota) that parks work instead of calling the API. A burst of jobs drains **without provider 429s**.
- Built **fault-tolerant retries**: separate budgets for 429s and transient errors, exponential backoff through
  RabbitMQ TTL queues, and a **dead-letter queue** with admin replay. Graceful degradation publishes partial
  results.
- Integrated **Gemini (text and vision), Whisper and ffmpeg**: chunked map-reduce summarization with structured
  output, real frame capture at LLM-flagged timestamps, and vision-grounded captions. I also fixed LLM
  timestamp-format errors found in live testing.
- Shipped with **Docker Compose** (horizontally scalable workers, health checks, multi-arch images),
  **Prometheus/Grafana** monitoring, fault injection for live demos, and **116 automated tests**.

**Skills keywords:** Distributed Systems · Message Queues · RabbitMQ · Fault Tolerance · Idempotency · Rate
Limiting · Redis · PostgreSQL · FastAPI · Python asyncio · Docker · Microservices · LLM Integration · Gemini ·
Whisper · ffmpeg · Chrome Extensions · OAuth 2.0 · Notion API · Prometheus · Grafana · pytest

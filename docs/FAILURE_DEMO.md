# Failure Demo: Cheat Sheet

The four failure modes the grader will trigger, in order. Use a short (4–8 min) video with slides, and always
put the URL in quotes.

**Setup** (once, before you start):

| Terminal 1 (commands) | Terminal 2 (keep visible) |
|---|---|
| `python scripts/demo.py faults clear` | `python scripts/demo.py live` |

---

## 1. HTTP 429 (rate limits)

```bat
python scripts/demo.py faults set llm_429=2 youtube_429=1 notion_429=1
```

Click **Take Notes** on a video.

**Show:**
- the popup says *"…is busy, retrying in Ns"*, never an error;
- the live view shows purple `HTTP 429 from youtube`, then `llm`, then `notion`;
- the job still ends **Done**.

**Say:** "A 429 is re-queued with backoff on its own budget of 6, so being throttled never fails a job."

## 2. Worker crash

```bat
python scripts/demo.py crash "https://www.youtube.com/watch?v=VIDEO_ID"
```

**Show:**
- the live view shows red `KILLED (SIGKILL, exit 137)`, then yellow `TOOK OVER` on another worker about 1 s
  later;
- the script prints `recovery: … took over N s after the kill`;
- Notion has **one** page for this job.

**Say:** "We ack only after the stage's output is saved, so RabbitMQ redelivers the unacked message. Stages are
idempotent, and the page title marker prevents duplicates."

Then restore the worker:

```bat
docker compose --profile obs up -d --scale worker=3
```

## 3. Frames fail (graceful degradation)

```bat
python scripts/demo.py faults set frame_fail_rate=0.5
python scripts/demo.py submit "https://www.youtube.com/watch?v=CxGSnA-RTsA" --watch
python scripts/demo.py faults clear
```

Use a video that produces several frames. This one gives 6, so about half fail.

**Show:**
- the status ends `COMPLETED_WITH_WARNINGS`, with `frames_published` lower than `frames_requested` and a
  `FRAME_EXTRACTION_FAILED` warning for each lost frame;
- the Notion page has the text and the surviving frames.

**Say:** "A failed frame is left out, never substituted. The text is always published."

For a text-only page, run `faults set frame_fail_rate=1.0`, click **Take Notes**, then `faults clear`.

## 4. Dead-letter queue

```bat
python scripts/demo.py submit "https://www.youtube.com/watch?v=VIDEO_ID" --unavailable --watch
python scripts/demo.py dlq
```

**Show:**
- attempts 1/5 … 4/5 with backoff, then `DEAD_LETTERED`;
- `demo.py dlq` lists the job;
- RabbitMQ (<http://localhost:15672>, `notes`/`notes`) → **Queues** → `jobs.dlq` holds 1 message. Refresh after
  about 5 s.

**Say:** "Bounded and configurable (`MAX_ATTEMPTS=5`). After that the job is parked for inspection, not retried
forever."

---

## 5. Kill the gateway mid-job

```bat
python scripts/demo.py faults set stage_delay_sec=8
python scripts/demo.py submit "https://www.youtube.com/watch?v=CxGSnA-RTsA"
```

The first line slows the stages down so you have time to act. Wait about 10 s, until the live view shows
`SUMMARIZING started`.

```bat
docker compose stop gateway
curl http://localhost:8080/healthz
```

curl can't connect, but the live view **keeps advancing the job**.

```bat
timeout /t 15
docker compose start gateway
timeout /t 5
python scripts/demo.py watch JOB_ID
python scripts/demo.py faults clear
```

Use the job ID printed by `submit`. The job shows its real progress and ends `COMPLETED`.

**Say:** "The gateway is only the front door. State is in Postgres and work flows through RabbitMQ, so workers
never need it."

## 6. Restart RabbitMQ (a queued job survives)

```bat
docker compose stop worker
python scripts/demo.py submit "https://www.youtube.com/watch?v=jmmW0F0biz0"
docker compose exec rabbitmq rabbitmqctl list_queues name messages_ready
```

With no workers running, the job waits, and `stage.transcribe` shows **1**.

```bat
docker compose restart rabbitmq
timeout /t 20
docker compose exec rabbitmq rabbitmqctl list_queues name messages_ready
```

`stage.transcribe` **still shows 1** after the restart.

```bat
docker compose start worker
python scripts/demo.py watch JOB_ID
```

The workers come back and the job ends `COMPLETED` with its Notion link.

**Say:** "Durable quorum queues with persistent messages survive a broker restart. The gateway only returns 202
after RabbitMQ confirms the message, so an accepted job is never lost."

## 7. Submit while RabbitMQ is down (optional)

```bat
docker compose stop rabbitmq
python scripts/demo.py submit "https://www.youtube.com/watch?v=jmmW0F0biz0"
docker compose start rabbitmq
timeout /t 20
python scripts/demo.py health
```

The submit fails cleanly with `503 … QUEUE_UNAVAILABLE`, never a silently lost job. Health is `ok` again after
the broker restarts.

---

## Bonus: burst (if asked)

Click **Take Notes** on 3–4 videos quickly, or
`python scripts/demo.py burst "URL1" "URL2" "URL3"`. Grafana's 429 panel stays at 0 for `llm`, because the
shared limiter queues the work.

## Reset afterwards

```bat
python scripts/demo.py faults clear
docker compose --profile obs up -d --scale worker=3
python scripts/demo.py health
```

`timeout /t N` pauses for N seconds; press any key to skip it. Each `submit` creates a Notion page and uses about
4 LLM requests.

# Demo Guide

This is the script for the live demo. Each scenario says **which requirement it proves**, **exactly what to do**,
**what you will see**, and **why the system behaves that way**, so you can explain it when the grader asks.

Total time: about **15–20 minutes**. Rehearse it fully at least once before demo day.

---

## 0. What the grader is looking for

| Spec requirement | Scenario |
|---|---|
| Four separate components, gateway does no pipeline work, health check | [S1](#s1-health-check-and-architecture-1-min) |
| Extension: button, one-time OAuth, readable progress, View in Notion | [S2](#s2-happy-path-a-real-video-to-a-notion-page-4-min) |
| Constraint B: real frames only, each with a caption | [S2](#s2-happy-path-a-real-video-to-a-notion-page-4-min) |
| End-to-end latency near the 20-minute cap | [S2](#s2-happy-path-a-real-video-to-a-notion-page-4-min) |
| Constraint A: reject videos over 20 minutes | [S3](#s3-constraint-a-a-video-over-20-minutes-1-min) |
| Failure 1: HTTP 429 from any external API | [S4](#s4-http-429-from-an-external-api-2-min) |
| Failure 2: worker crash, no lost or duplicated job | [S5](#s5-worker-crash-mid-job-2-min) |
| Failure 3: graceful degradation when frames fail | [S6](#s6-graceful-degradation-frames-fail-2-min) |
| Failure 4: dead-letter queue after bounded retries | [S7](#s7-dead-letter-queue-1-min) |
| Queue resilience: a burst with zero LLM 429s | [S8](#s8-burst-of-jobs-with-zero-llm-429s-3-min) |
| Scaling and killing individual components | [S9](#s9-scaling-and-killing-other-components-2-min) |
| "Left to your design" questions | [Q&A cheat sheet](#qa-cheat-sheet) |

---

## 1. Before demo day

### 1.1 Configuration (`.env`)
- `PIPELINE_MODE=real`.
- `RETRY_PROFILE=demo`. Backoff becomes 2 s / 4 s / 8 s instead of 10 s / 30 s / 90 s, so the DLQ demo
  takes about 25 s instead of minutes.
- `DEMO_FAULTS_ENABLED=true` (needed for fault injection and the debug options).
- `LLM_API_KEY`, `NOTION_OAUTH_CLIENT_ID` and `NOTION_OAUTH_CLIENT_SECRET` are set.
- After **any** `.env` change, run `docker compose ... up -d`. `docker compose restart` does **not** re-read `.env`.

### 1.2 A Notion token for the demo script
The extension uses its own OAuth token. `scripts/demo.py` submits jobs **directly to the API**, so it needs a
token of its own. Without one it sends a fake token, and any job that reaches PUBLISHING fails with a Notion
401 in real mode.

1. Get a token. The easiest is the extension's own: open the extension popup → right-click → **Inspect** →
   **Console**, and run:

   ```js
   chrome.storage.local.get("auth").then(r => console.log(r.auth.accessToken))
   ```

   Alternatively, create one: <https://app.notion.com/developers/connections> → **New connection** →
   **Authentication method: API token**, then give it access to your Video Notes page (page `•••` →
   **Connections** → **+ Add connection**).
2. Paste it into `NOTION_TOKEN=` in `.env`. `demo.py` reads it from there automatically, and the server never
   uses it. A shell variable with the same name overrides it.
3. Jobs go to `NOTION_DEFAULT_PARENT_ID` unless you also set `NOTION_PARENT_ID` in `.env`.

### 1.3 Pick and test your videos
Choose **lecture-style videos with English captions and real slides or diagrams**, for example a 3Blue1Brown
video or a CS lecture. Talking-head videos produce few frames. Write the URLs down:

| Purpose | Length | Used in |
|---|---|---|
| Main video | 15–20 min | S2 (latency near the cap) |
| Too long | over 20 min | S3 |
| Short videos ×4 | 4–8 min | S4, S5, S6, S8 |

Run each one once before the demo, so you know they work and how long they take. If YouTube blocks captions,
the Whisper fallback adds about 2 minutes on an 18-minute video.

### 1.4 Backups
- Record a screen capture of a full successful run (S2), in case YouTube or Gemini misbehaves live.
- `PIPELINE_MODE=stub` is the second fallback. Every failure scenario works in stub mode with no keys, because
  fake YouTube, LLM and Notion steps replace the real ones.
- Check the LLM quota before starting: `python scripts/demo.py health` → `daily_quota.remaining_today`.

---

## 2. Setup on the day (5 minutes before)

1. Start **Docker Desktop**.
2. Start the stack with monitoring and 3 workers:

   ```
   docker compose --profile obs up -d --build --scale worker=3
   python scripts/demo.py health
   ```

   On a Mac, use `python3` for every `python` command in this guide.
3. Chrome → `chrome://extensions` → **reload** Video Notes. Click the extension icon and check that Notion is
   connected.
4. Open these and arrange them so you can switch quickly:

| Window | Address | Used for |
|---|---|---|
| YouTube | your main video | Take Notes button |
| Extension popup | toolbar icon | progress |
| Terminal 1 | repo folder | `demo.py` commands |
| **Terminal 2** | `python scripts/demo.py live` | The live cluster timeline: keep it visible the whole time |
| RabbitMQ UI | <http://localhost:15672> (`notes` / `notes`) → **Queues** tab | queues, unacked messages, DLQ |
| Grafana | <http://localhost:3000> → dashboard **Video Notes Pipeline** | 429s, queue depth, workers |
| Notion | your **Video Notes** page | results |

5. Run `python scripts/demo.py faults clear` so no fault is left over from rehearsal.

---

## 3. The scenarios

### S1. Health check and architecture (1 min)

**Proves:** four independent components, and a health endpoint for a quick sanity check.

**Do:**

```
python scripts/demo.py health
docker compose ps
```

**You will see:**
- `"status": "ok"`, with `postgres`, `rabbitmq` and `redis` all `ok`;
- `workers.alive: 3` with their IDs;
- `pipeline_mode: real`, the LLM model, and the remaining daily LLM quota;
- `docker compose ps` lists the gateway, rabbitmq, postgres, redis and three worker containers, each running
  separately.

**Why:** `/healthz` actively checks each dependency: a Postgres query, a RabbitMQ connection and a Redis
`PING`. It counts live workers from heartbeat keys they refresh in Redis. If any dependency is down it returns
HTTP 503, so you never submit a job into a half-started stack.

**Say:** "The gateway only accepts and tracks jobs; all pipeline work happens in the worker containers, which
pull from RabbitMQ. Postgres holds job state, Redis holds the shared rate limits."

---

### S2. Happy path: a real video to a Notion page (4 min)

**Proves:**
- the extension requirements: button, one-time OAuth, readable progress, View in Notion;
- the four-stage pipeline;
- Constraint B (real frames with captions);
- end-to-end latency.

**Do:**
1. Open the **15–20 minute** video. Point out the 📝 **Take Notes** button in the player toolbar.
2. Click it. A toast says *"✓ Queued! Click the Video Notes icon to follow progress."*
3. Open the popup and narrate the steps as they light up: **Queued → Transcribing → Summarizing → Extracting
   Frames → Publishing → Done**.
4. While it runs, navigate to another video. The button reappears there, because it survives YouTube's in-page
   navigation.
5. When it's done, click **View in Notion** and walk through the page. Note the total time for the latency
   criterion.

**You will see on the Notion page:**
- a title, a TL;DR, and sections in video order, each with bullets;
- frames of slides or diagrams, each with a caption. The caption says what the frame shows and why it was
  picked, and links back to that moment in the video.

**Why it behaves this way:**
- **Button survives navigation:** YouTube is a single-page app. The content script listens for YouTube's own
  navigation events and watches the page for changes, then re-inserts the button and reads the video ID at
  click time.
- **One-time OAuth:** the extension does the Notion OAuth once with `chrome.identity` and stores the token. The
  gateway swaps the code for a token using the client secret, which never leaves the server. The token goes
  with each job, encrypted inside queue messages, and is never stored in the database.
- **The submit is instant:** the gateway validates, saves a `QUEUED` row, publishes a message, and returns 202.
  It does no pipeline work.
- **Transcribing:** captions come from YouTube. If YouTube blocks them, the worker downloads the audio and runs
  Whisper locally. The worker also learns the true duration here.
- **Summarizing:** the transcript is chunked. Each chunk goes to Gemini with a strict JSON schema, which returns
  sections plus "visual moments": timestamps where a slide or diagram is likely. Chunks are merged in order.
- **Extracting frames (Constraint B):**
  - ffmpeg seeks directly to each timestamp in the real video stream and grabs one frame.
  - A vision call then looks at the actual pixels. It drops talking-head frames and writes the caption from
    what is visible. It is never shown the predicted caption, so it can't just copy it.
  - Nothing is ever generated or substituted.
- **Publishing:** frames are uploaded with Notion's File Upload API and the page is built from blocks.
- **The popup is readable:** it polls `GET /jobs/{id}` and maps each status and error code to a plain sentence,
  never raw JSON.

**Show the plumbing (optional, 30 s):** `python scripts/demo.py events <job_id>` prints the audit log. It
shows each stage claimed, with timestamps and which worker ran it. Different stages often run on different
workers.

---

### S3. Constraint A: a video over 20 minutes (1 min)

**Proves:** videos over 20 minutes are rejected deterministically and never processed.

**Do:**
1. Open the **over-20-minute** video and click **Take Notes**.
2. *(Optional, server-side check)* `python scripts/demo.py submit <long-video-url> --watch`

**You will see:**
1. An instant toast: *"This video is longer than 20 minutes, which isn't supported."* No job is created.
2. The job goes `QUEUED → TRANSCRIBING → FAILED` with code `VIDEO_TOO_LONG` within seconds. It makes no LLM
   calls and captures no frames.

**Why:** the extension reads the player's duration and rejects the video before sending anything. A client can
be bypassed, so the worker re-checks the **true** duration from YouTube in the first stage. Too long is a
**fatal** error: retrying would never help, so the job goes straight to `FAILED`, not to the retry path.

---

### S4. HTTP 429 from an external API (2 min)

**Proves:** 429s from **any** of the three APIs are retried with backoff and shown as waiting, not as an error.

**Do:**

```
python scripts/demo.py faults set llm_429=2
```

Then click **Take Notes** on a short video and watch the popup. Afterwards, repeat with `notion_429=2` or
`youtube_429=2` to show it isn't only the LLM.

```
python scripts/demo.py faults clear
```

**You will see:**
- The popup step turns amber: *"The AI service is busy, retrying in 2s (attempt 1 of 6)"*, then *"…(attempt 2
  of 6)"*. With `RETRY_PROFILE=prod` the waits would be 10 s and 30 s.
- The job then **completes normally**, and is never shown as failed.
- Grafana's **Retries scheduled** panel shows the retries. The **HTTP 429s from external APIs** panel stays at 0,
  because it counts only real 429s returned by a provider, and these are injected before any request is sent.
- `python scripts/demo.py events <job_id>` shows the `RATE_LIMITED` events.

**Why:**
- The fault makes the next N calls to that API raise a synthetic HTTP 429 at the same point a real one would
  appear, so the real handling path runs.
- A 429 becomes a `RateLimited` error. The worker saves the retry state, then puts the stage message on a
  **RabbitMQ TTL queue** (for example `retry.summarize.2s`). When the delay expires, RabbitMQ dead-letters the
  message back onto the stage queue for any worker to pick up.
- The worker acks the original message only after the delayed copy is safely published, so nothing is lost
  during the wait.
- **429s have their own budget** (`RL_MAX_RETRIES=6`), separate from real errors (`MAX_ATTEMPTS=5`). Being
  throttled is not the job's fault, so throttling alone never sends a job to the DLQ.
- If the API sends a `Retry-After` header, the wait honours it.

---

### S5. Worker crash mid-job (2 min)

**Proves:** a killed worker's job is reassigned, nothing is lost, and **no duplicate Notion page** appears.

**Do:** with `NOTION_TOKEN` set in this terminal:

```
python scripts/demo.py crash <short-video-url>
```

The script:
1. adds a 6-second delay in each stage (so the kill lands mid-stage);
2. submits the job and waits for `EXTRACTING_FRAMES`;
3. finds which worker container holds the job and **SIGKILLs** it;
4. keeps watching until the job finishes.

Afterwards, restart the killed worker: `docker compose --profile obs up -d --scale worker=3`.

**You will see:**
- In the **live view** (terminal 2), the whole story in order:
  1. `worker-3 … EXTRACTING_FRAMES started`;
  2. `worker-3 KILLED (SIGKILL, exit 137)`;
  3. about a second later, `worker-1 … EXTRACTING_FRAMES TOOK OVER: message redelivered by RabbitMQ`;
  4. then `PUBLISHING started` and `COMPLETED`.
- `SIGKILL worker <id> (container <name>)` printed, and that container shown as exited in `docker compose ps`
  and Docker Desktop.
- In the RabbitMQ UI, the stage message flips from **Unacked** back to **Ready**, then is taken by another
  worker.
- The job continues and completes: *"recovered and finished N s after the kill"*.
- The event log shows a `REDELIVERED` event, and a different worker ID finishing the job.
- In Notion there is **exactly one** new page for this job.
- Grafana's **Redeliveries after worker crash** panel ticks up.

**Why:**
- **No job lost:**
  - A worker acks a stage message **only after** it has saved the stage's output to Postgres **and** RabbitMQ
    has confirmed the next stage's message.
  - SIGKILL gives the worker no chance to clean up. Its TCP connection to RabbitMQ just drops.
  - RabbitMQ sees the unacked message on a dead connection and **redelivers it immediately**.
  - No timeout is involved, which is why recovery takes about a second, not minutes.
- **Safe to repeat (idempotent):**
  - The new worker claims the stage with a compare-and-set on the job's state in Postgres, so two workers can
    never both run it.
  - Work already saved is skipped: frames already captured, LLM chunks already summarized.
  - Only the interrupted stage is redone, not the whole job.
- **No duplicate Notion page:**
  - Notion has no idempotency keys, so the page title carries a short job marker, and publishing tracks its own
    sub-state.
  - If a worker died right after Notion created the page, the retry **finds that page and finishes it** instead
    of creating a second one.
- **Crash loops are capped:** a message that keeps killing workers is stopped by the quorum queue's
  delivery-limit (`BROKER_DELIVERY_LIMIT=5`) and sent to the DLQ.

---

### S6. Graceful degradation: frames fail (2 min)

**Proves:** when frame extraction fails, the job still publishes what worked, as `COMPLETED_WITH_WARNINGS`.
If every frame fails, it still publishes a text-only page.

**Do:**

```
python scripts/demo.py faults set frame_fail_rate=0.5
```

Click **Take Notes** on a video that produces **several frames**. "COMPUTER SCIENCE explained in 17 Minutes"
(`CxGSnA-RTsA`) gives 6. With only 1 frame, a 50% rate is a coin toss between "nothing failed" and
"text-only". Then run it again with `frame_fail_rate=1.0` for the text-only case. Run `faults clear`
afterwards.

`--fail-frames 30,90` and the extension's Options → *force frame timestamps to fail* only fail a frame the LLM
placed at **exactly** that second. They are only useful once you know a video's frame timestamps (shown at the
start of each Notion caption).

**You will see:**
- The popup finishes with a **warning** state and lists the omitted timestamps.
- `GET /jobs/{id}/results` (printed by `--watch`) shows `frames_requested: 6, frames_published: 3`, plus a
  `FRAME_EXTRACTION_FAILED` warning for each omitted timestamp.
- The Notion page has all the text and only the frames that succeeded. With `1.0` it is text only.

**Why:**
- Each frame is captured separately and its outcome saved. A failure is recorded as a warning on the job, never
  an error.
- Frames are **optional enrichment**: the stage moves to PUBLISHING with 0 or more frames, as the spec's state
  table allows.
- Constraint B forbids substitutes, so a failed frame is simply **left out**, never replaced with another image.
- The final status is chosen from the warnings: any omitted frame means `COMPLETED_WITH_WARNINGS`.

---

### S7. Dead-letter queue (1 min)

**Proves:** a job that keeps failing is retried a bounded, configurable number of times, then parked in a DLQ
for inspection instead of retrying forever.

**Do:**

```
python scripts/demo.py submit <any-url> --unavailable --watch
python scripts/demo.py dlq
```

Then open the RabbitMQ UI → **Queues** → `jobs.dlq` → *Get messages* to show the parked message.

**You will see:**
- `TRANSCRIBING` with *"waiting… attempt 1/5"*, 2/5, 3/5, 4/5, with backoff between them (2, 4, 8 s in
  demo profile).
- On the 5th failure, the status becomes **`DEAD_LETTERED`**. The popup says *"Couldn't process after 5
  attempts"*.
- `demo.py dlq` lists the job with its error code `VIDEO_UNAVAILABLE`, and `jobs.dlq` holds the message.

**Why:**
- `--unavailable` makes the first stage raise the same "video unavailable" error a private or removed video
  would.
- That error is classed as **transient**, because YouTube does return it temporarily. So it gets backoff
  retries.
- After `MAX_ATTEMPTS=5` the worker stops retrying. It marks the job `DEAD_LETTERED` and routes the message
  through a dead-letter exchange to `jobs.dlq`.
- **Bounded, configurable, demonstrable:** both the attempt budget and the backoff schedule come from `.env`.
- **Replay after fixing the cause.** The Notion token must be sent again, because the server never stores it.

  PowerShell:

  ```powershell
  Invoke-RestMethod -Method Post -Uri http://localhost:8080/admin/dlq/<job_id>/replay `
    -Headers @{Authorization = "Bearer <ADMIN_TOKEN>"} -ContentType application/json `
    -Body (@{notion_token = $env:NOTION_TOKEN} | ConvertTo-Json)
  ```

  macOS:

  ```bash
  curl -X POST http://localhost:8080/admin/dlq/<job_id>/replay -H "Authorization: Bearer <ADMIN_TOKEN>" \
    -H "Content-Type: application/json" -d "{\"notion_token\":\"$NOTION_TOKEN\"}"
  ```

  Only `FAILED` or `DEAD_LETTERED` jobs can be replayed. A job whose cause isn't fixed will simply
  dead-letter again.
- A natural trigger is a private or removed video. You can't click the button on one (you can't watch it), so
  the flag simulates it.

---

### S8. Burst of jobs with zero LLM 429s (3 min)

**Proves:** many jobs submitted quickly queue up and drain **without a single 429 from the LLM provider**. This
is an explicit evaluation criterion.

**Do:**
1. Put Grafana on screen, set to the last 15 minutes.
2. Click **Take Notes** on 4–5 different short videos in a row, as fast as you can. Alternatively:

   ```
   python scripts/demo.py burst <url1> <url2> <url3> <url4>
   ```

3. Watch the popup, RabbitMQ and Grafana while they drain.

**You will see:**
- **Queue depth per stage** rises, then falls back to zero.
- **Workers up / busy:** all 3 workers are busy. The event log shows different workers handling different jobs.
- **Shared rate-limiter wait p95** rises: workers are *waiting their turn* for the LLM.
- **HTTP 429s from external APIs** stays at **0** for `llm`.
- All jobs finish. The ones started first finish first.

**Why:**
- Each video needs several LLM calls (one per chunk, one for the TL;DR, one vision call), so 5 videos exceed
  the free tier's ~15 requests/minute.
- Before **every** LLM call, a worker must reserve capacity from a **rate limiter in Redis shared by all
  workers**. It checks requests/min (12), tokens/min (200K), requests/day (400) and calls in flight (2), set at
  80% of the Gemini free tier.
- The check is an atomic Lua script, so workers can't race past it.
- If there's no capacity, the worker briefly waits. If the wait would be long, it parks the stage in a delay
  queue **without spending retry budget** and moves on to other work.
- The provider is never called over the limit, so it never sends a 429. That's prevention, not retries.
- **Adding workers doesn't break it:** the limit is global, not per worker.
- **Started jobs finish first:** workers check later-stage queues before earlier ones.

---

### S9. Scaling and killing other components (2 min)

**Proves:** each component runs, scales and fails independently.

**Do and explain:**

| Action | Command | What happens and why |
|---|---|---|
| Scale up | `docker compose --profile obs up -d --scale worker=5` | `health` shows 5 workers. New workers just start pulling from the same queues, with no registration or config change |
| Stop the gateway mid-job | `docker compose stop gateway`, wait 10 s, then `docker compose start gateway` | The job keeps progressing and is done when the gateway returns. Workers never talk to the gateway; they only use RabbitMQ, Postgres and Redis |
| Restart the broker | `docker compose restart rabbitmq` | Workers log a reconnect and carry on, and no messages are lost. The queues are **durable quorum queues** with persistent messages, and clients reconnect automatically |
| Kill a worker with no job | `docker kill <worker container>` | Nothing to recover: the other workers keep pulling |

Always repeat `--scale worker=N` on later `up` commands, or Compose goes back to 2 workers.

---

## 4. Reset between scenarios

```
python scripts/demo.py faults clear
docker compose --profile obs up -d --scale worker=3     # brings back any killed worker
python scripts/demo.py health
```

---

## Q&A cheat sheet

These are the "left to your design" choices the spec says you must justify.

| Question | Answer |
|---|---|
| **Why RabbitMQ?** | It gives per-message acks with **immediate redelivery when a consumer dies**, which is exactly the crash behaviour required. Dead-letter exchanges give the DLQ, TTL queues give backoff (no plugins needed), quorum queues are durable and replicated, and `x-delivery-limit` stops crash loops. Redis Streams would need hand-written claim timeouts; Kafka has no per-message ack or DLQ |
| **How is job state stored?** | In a Postgres `jobs` table with a strict state machine. Every transition is a **compare-and-set**: "update only if the status is still X", so a duplicate or late message can't move a job backwards or run a stage twice. A `job_events` table logs every transition, retry and redelivery, with the worker ID. Stage outputs (transcript, notes, frames) are saved for reuse after a crash |
| **How is the LLM limit coordinated?** | A **Redis sliding-window limiter** (atomic Lua) that every worker must pass before each call: requests/min, tokens/min, requests/day and concurrency leases. It is set at 80% of the provider's limit. Full capacity means wait or park, never call, so the provider never needs to send a 429 |
| **Worker topology?** | **Generalist workers, one message per stage.** Any worker can run any stage, so any worker can take over after a crash. Per-stage messages mean a crash only redoes one stage. Workers check later stages first, so started jobs finish first. Specialised workers are still possible with `WORKER_STAGES` |
| **At-least-once, but no duplicates?** | Ack only after the stage's output is saved **and** the next message is broker-confirmed. Redelivery is made safe by idempotent stages (CAS claims, skipping saved work) and Notion page dedup. That gives at-least-once delivery with effectively exactly-once results |
| **Why separate retry budgets?** | A 429 means "slow down", not "broken". Mixing them would send healthy jobs to the DLQ during a burst |
| **LLM choice?** | The Gemini free tier (`gemini-3.1-flash-lite`): no cost, fast, structured JSON output and vision. Falls back to `gemini-3.5-flash-lite` only when the primary is overloaded or out of daily quota. Ollama and any OpenAI-compatible API are drop-in alternatives |
| **Transcript method?** | `youtube-transcript-api`, then yt-dlp caption tracks, then **local Whisper** on the audio if YouTube blocks caption downloads, which it often does for server IPs |
| **Frame extraction?** | yt-dlp resolves the stream URL. **ffmpeg seeks straight to the timestamp** and decodes one frame, without downloading the whole video. A batched vision call checks the frames and captions them from the pixels |
| **Extension tooling?** | Plain Manifest V3, no build step: load the folder unpacked. A fixed key in the manifest gives a stable extension ID, so the Notion redirect URI is the same on every machine |
| **Where's the Notion token kept?** | Only in the extension. It is sent with each job, **encrypted** inside queue messages, and never written to the database or logs. The OAuth client secret stays on the server |
| **Why did a timestamp/caption bug happen?** | In live testing, the small model wrote "7:10" as 710 seconds, and the vision check echoed the predicted caption. Fixes: the transcript now uses plain seconds, a repair step converts MM:SS digits, and the vision call never sees the predicted caption |

---

## Troubleshooting during the demo

| Symptom | Fix |
|---|---|
| `health` shows `workers.alive: 0` | `docker compose logs worker --tail 50`. Usually a bad `.env` value; fix it and run `up -d` |
| Popup says it can't reach the server | Gateway not running (`docker compose ps`), or the extension's Options page has the wrong gateway URL |
| Job `FAILED` with a Notion 401 from `demo.py` | `NOTION_TOKEN` in `.env` is empty or wrong (see 1.2) |
| "Notion page wasn't found" | Share the Video Notes page with the connection (page `•••` → Connections) |
| Transcribing takes minutes | YouTube blocked captions and Whisper is running. This is expected; mention the fallback |
| `LLM_DAILY_QUOTA` / quota 0 in `health` | The day's free quota is used up. Switch `LLM_API_KEY` to a key from **another Google Cloud project**, then `up -d` (the limiter counts per key) |
| Popup shows retries you didn't cause | A fault is still set: `demo.py faults show`, then `faults clear` |
| Worker count dropped to 2 | You ran `up` without `--scale worker=3` |

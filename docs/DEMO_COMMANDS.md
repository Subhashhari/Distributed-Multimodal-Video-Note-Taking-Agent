# Demo Commands

Every command for the demo, in order, with one line on why we run it. The full explanations are in
[DEMO.md](DEMO.md).

Run everything from the repo folder in **Windows cmd**. On macOS: use `python3`, `cp` instead of `copy`, and
`export VAR=value` instead of `set VAR=value`.

---

## 1. First-time setup (once per machine)

```bat
copy .env.example .env
```
Creates your local config from the template. `.env` is never committed.

```bat
python -c "import base64,os;print(base64.urlsafe_b64encode(os.urandom(32)).decode())"
```
Generates `MESSAGE_ENC_KEY`, which encrypts the Notion token inside queue messages. Paste it into `.env`.

```bat
python -c "import secrets;print(secrets.token_urlsafe(24))"
```
Generates `ADMIN_TOKEN`, which protects the admin endpoints (DLQ, faults, events). Paste it into `.env`.

Then fill in `LLM_API_KEY`, `NOTION_OAUTH_CLIENT_ID` and `NOTION_OAUTH_CLIENT_SECRET`, and set
`PIPELINE_MODE=real`, `RETRY_PROFILE=demo` and `DEMO_FAULTS_ENABLED=true`. Load the extension once:
`chrome://extensions` → Developer mode → **Load unpacked** → the `extension/` folder.

---

## 2. Start the stack (every time, and after any `.env` change)

```bat
docker compose --profile obs up -d --build --scale worker=3
```
Builds the images and starts the gateway, RabbitMQ, Postgres, Redis, Prometheus, Grafana and 3 workers. It
also recreates containers so `.env` changes take effect. `restart` would not pick them up.

```bat
python scripts/demo.py faults clear
```
Removes any fault left over from rehearsal, so the demo starts clean.

```bat
python scripts/demo.py live
```
**Run this in a second terminal and keep it on screen the whole demo.** It shows one live timeline of the
cluster: which worker started which stage of which job, retries and 429 waits, completions, and containers
being killed (exit 137) or started. Run every other command in the first terminal.

*Once:* paste your Notion token into `NOTION_TOKEN=` in `.env`. Get it from the extension popup → right-click
→ Inspect → Console:

```js
chrome.storage.local.get("auth").then(r => console.log(r.auth.accessToken))
```

`demo.py` submits jobs itself, so it needs a real token or script-submitted jobs fail at publishing. It reads
the token from `.env` automatically, and the server never uses it.

---

## 3. S1: health and architecture

```bat
python scripts/demo.py health
```
Proves the gateway can reach Postgres, RabbitMQ and Redis, shows 3 live workers, and shows the LLM quota left
today.

```bat
docker compose ps
```
Shows each component running as its own container, as the spec requires.

---

## 4. S2: happy path (real video to Notion)

*In the browser:* open a 15–20 minute lecture video → 📝 **Take Notes** → follow the popup → **View in
Notion**. This proves the extension, the four stages, real frames with captions (Constraint B), and the
latency near the cap.

```bat
python scripts/demo.py events JOB_ID
```
Prints the job's audit log: every state change, which worker ran each stage, and when.

---

## 5. S3: Constraint A (over 20 minutes)

*In the browser:* click **Take Notes** on a video longer than 20 minutes. The extension rejects it instantly.

```bat
python scripts/demo.py submit https://www.youtube.com/watch?v=LONG_VIDEO_ID --watch
```
Proves the server also enforces the limit. The worker checks the true duration and fails the job with
`VIDEO_TOO_LONG` before any LLM or frame work.

---

## 6. S4: HTTP 429 from each external API

```bat
python scripts/demo.py faults set llm_429=2
```
The next 2 Gemini calls fail with a fake 429. Then click **Take Notes**: the popup shows "busy, retrying…"
and the job still completes.

```bat
python scripts/demo.py faults set notion_429=2
```
Same for Notion, because the spec requires 429 handling for all three APIs.

```bat
python scripts/demo.py faults set youtube_429=2
```
Same for YouTube, the third API.

```bat
python scripts/demo.py faults show
```
Shows which faults are still active. The counters run down to 0 as they fire.

```bat
python scripts/demo.py faults clear
```
Resets all faults before the next scenario.

---

## 7. S5: worker crash mid-job

```bat
python scripts/demo.py crash https://www.youtube.com/watch?v=SHORT_VIDEO_ID
```
Submits a job, SIGKILLs its worker during frame extraction, and shows another worker resuming it within
about 1 s with exactly one Notion page.

```bat
docker compose --profile obs up -d --scale worker=3
```
Brings the killed worker back, so the next scenarios have 3 workers again.

---

## 8. S6: graceful degradation (frames fail)

```bat
python scripts/demo.py faults set frame_fail_rate=0.5
```
Half the frame captures fail. Click **Take Notes**: the page is published with the surviving frames as
`COMPLETED_WITH_WARNINGS`.

```bat
python scripts/demo.py faults set frame_fail_rate=1.0
```
Every frame fails. The job still publishes a text-only page instead of failing.

```bat
python scripts/demo.py faults set frame_fail_rate=0.5
python scripts/demo.py submit "https://www.youtube.com/watch?v=CxGSnA-RTsA" --watch
```
The script version of the 50% test, on a video that gives 6 frames, so the result is almost always partial.
`--watch` prints `frames_requested`, `frames_published` and a warning per omitted frame. Avoid
`--fail-frames 30,90`: it only fails frames at exactly those seconds.

```bat
python scripts/demo.py faults clear
```
Turns frame failures back off.

---

## 9. S7: dead-letter queue

```bat
python scripts/demo.py submit https://www.youtube.com/watch?v=ANY_VIDEO_ID --unavailable --watch
```
Simulates a private or removed video. You see attempts 1–4 with backoff, then `DEAD_LETTERED` on the 5th
failure.

```bat
python scripts/demo.py dlq
```
Lists the parked jobs and their error codes. Also show `jobs.dlq` in the RabbitMQ UI at
<http://localhost:15672> (`notes` / `notes`).

```bat
curl -X POST http://localhost:8080/admin/dlq/JOB_ID/replay -H "Authorization: Bearer YOUR_ADMIN_TOKEN" -H "Content-Type: application/json" -d "{\"notion_token\":\"%NOTION_TOKEN%\"}"
```
Optional: shows a dead-lettered job can be replayed after its cause is fixed. The token is re-sent because the
server never stores it.

```bat
python scripts/demo.py faults set transient_error=2
```
Optional: the next 2 stage runs fail with a temporary error, showing the normal retry path
("Hit a temporary problem, retrying…").

---

## 10. S8: burst with zero LLM 429s

*In the browser:* open Grafana at <http://localhost:3000> → **Video Notes Pipeline**, then click **Take
Notes** on 4–5 short videos quickly.

```bat
python scripts/demo.py burst URL1 URL2 URL3 URL4
```
The script version of the burst. Queue depth rises and drains, all workers are busy, and the LLM 429 panel
stays at 0 because the shared limiter makes jobs wait instead of exceeding the limit.

---

## 11. S9: scaling and killing other components

```bat
docker compose --profile obs up -d --scale worker=5
```
Adds 2 workers with no config change. They start pulling from the same queues, and the global LLM limit still
holds.

```bat
python scripts/demo.py health
```
Confirms `workers.alive: 5`.

```bat
docker compose stop gateway
```
Shows that in-flight jobs keep progressing without the gateway: workers only use RabbitMQ, Postgres and Redis.

```bat
docker compose start gateway
```
Brings the API back. The job is there with its progress.

```bat
docker compose restart rabbitmq
```
Shows that durable queues survive a broker restart, and workers reconnect on their own.

```bat
docker compose --profile obs up -d --scale worker=3
```
Back to 3 workers.

---

## 12. Useful anytime

```bat
python scripts/demo.py watch JOB_ID
```
Follows one job's status live in the terminal.

```bat
docker compose logs worker --tail 50
```
Shows the workers' recent logs, which is the first place to look if something fails.

```bat
docker compose exec postgres psql -U notes -d notes -c "UPDATE jobs SET status='FAILED', error=jsonb_build_object('code','CANCELLED','message','Cancelled by admin') WHERE id::text LIKE 'JOBID_PREFIX%' AND status NOT IN ('COMPLETED','COMPLETED_WITH_WARNINGS','FAILED','DEAD_LETTERED');"
```
Cancels a job. Workers drop the messages of finished jobs, so it never runs again.

```bat
docker compose down
```
Stops everything after the demo. Data such as jobs and queues is kept.

```bat
docker compose down -v
```
Stops everything **and deletes all data**: a completely fresh start. Don't run this before showing old jobs.

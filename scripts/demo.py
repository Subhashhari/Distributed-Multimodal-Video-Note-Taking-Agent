#!/usr/bin/env python3
"""Demo helper for the grader scenarios. Standard library only: works with any Python 3.9+ (incl. macOS python3).

  python scripts/demo.py health
  python scripts/demo.py submit https://youtu.be/VIDEO [--watch] [--fail-frames 30,90] [--unavailable]
  python scripts/demo.py watch JOB_ID
  python scripts/demo.py events JOB_ID
  python scripts/demo.py faults show | clear | set llm_429=2 notion_429=1 frame_fail_rate=0.5 stage_delay_sec=8
  python scripts/demo.py crash URL           # submit, wait for EXTRACTING_FRAMES, SIGKILL that worker, watch
  python scripts/demo.py burst URL [URL ...] # submit many quickly, watch them drain
  python scripts/demo.py dlq
  python scripts/demo.py live                # one readable timeline: which worker runs what, crashes, retries

Environment: GATEWAY (default http://localhost:8080). NOTION_TOKEN, NOTION_PARENT_ID and ADMIN_TOKEN are read
from the shell, else from .env. NOTION_TOKEN must be real in real mode; any 20+ chars work in stub mode.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
GATEWAY = os.environ.get("GATEWAY", "http://localhost:8080").rstrip("/")
TERMINAL = {"COMPLETED", "COMPLETED_WITH_WARNINGS", "FAILED", "DEAD_LETTERED"}


def env_file_value(key: str) -> str:
    try:
        for line in (ROOT / ".env").read_text(encoding="utf-8").splitlines():
            if line.startswith(f"{key}="):
                return line.split("=", 1)[1].strip()
    except OSError:
        pass
    return ""


ADMIN = os.environ.get("ADMIN_TOKEN") or env_file_value("ADMIN_TOKEN")
# Real-mode jobs need a real Notion token: from the shell, else NOTION_TOKEN in .env (demo script only;
# the server never reads it). The fallback is a dummy that only works in stub mode.
NOTION_TOKEN = (os.environ.get("NOTION_TOKEN") or env_file_value("NOTION_TOKEN")
                or "ntn_demo_token_for_stub_mode_000000")
NOTION_PARENT_ID = os.environ.get("NOTION_PARENT_ID") or env_file_value("NOTION_PARENT_ID")


def call(method: str, path: str, body: dict | None = None, admin: bool = False, headers: dict | None = None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(f"{GATEWAY}{path}", data=data, method=method)
    req.add_header("Content-Type", "application/json")
    if admin:
        req.add_header("Authorization", f"Bearer {ADMIN}")
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            return r.status, json.loads(r.read() or b"null")
    except urllib.error.HTTPError as e:
        try:
            return e.code, json.loads(e.read() or b"null")
        except json.JSONDecodeError:
            return e.code, None
    except urllib.error.URLError as e:
        sys.exit(f"Can't reach the gateway at {GATEWAY}: {e.reason}")


def submit(url: str, debug: dict | None = None) -> str:
    body = {"youtube_url": url, "notion_token": NOTION_TOKEN}
    if NOTION_PARENT_ID:
        body["notion_parent_id"] = NOTION_PARENT_ID
    if debug:
        body["debug"] = debug
    status, data = call("POST", "/jobs", body, headers={"Idempotency-Key": str(uuid.uuid4())})
    if status != 202:
        sys.exit(f"Submit failed ({status}): {data}")
    print(f"submitted {data['job_id']}  video={data['video_id']}")
    return data["job_id"]


def fmt(j: dict) -> str:
    line = f"{j['status']:<24} {j['progress']:>3}%"
    if j.get("retry"):
        r = j["retry"]
        line += f"  waiting: {r['reason']} {r.get('api') or ''} attempt {r['attempt']}/{r['max_attempts']}"
    if j.get("error"):
        line += f"  error: {j['error'].get('code')}"
    if j.get("warnings"):
        line += f"  warnings: {len(j['warnings'])}"
    return line


def watch(job_id: str, quiet_after: str | None = None) -> dict:
    last = None
    while True:
        _, j = call("GET", f"/jobs/{job_id}")
        line = fmt(j)
        if line != last:
            print(f"  {time.strftime('%H:%M:%S')}  {line}")
            last = line
        if j["status"] in TERMINAL:
            _, res = call("GET", f"/jobs/{job_id}/results")
            print(json.dumps(res, indent=2))
            return j
        if quiet_after and j["status"] == quiet_after:
            return j
        time.sleep(1)


def worker_of(job_id: str) -> str | None:
    _, ev = call("GET", f"/admin/jobs/{job_id}/events", admin=True)
    ids = [e["worker_id"] for e in (ev or {}).get("events", []) if e.get("worker_id")]
    return ids[-1] if ids else None


def cmd_crash(url: str) -> None:
    call("POST", "/admin/faults", {"stage_delay_sec": 6}, admin=True)
    job = submit(url)
    print("waiting for EXTRACTING_FRAMES ...")
    watch(job, quiet_after="EXTRACTING_FRAMES")
    time.sleep(2)
    wid = worker_of(job)
    container = wid.rsplit("-", 1)[0] if wid else None
    workers_before = len((call("GET", "/healthz")[1] or {}).get("workers", {}).get("ids", [])) or 2
    print(f"SIGKILL worker {wid} (container {container}) mid-frame-extraction")
    subprocess.run(["docker", "kill", "-s", "KILL", container], check=False, capture_output=True)
    t_kill = datetime.now(timezone.utc)  # noqa: UP017 (script supports Python 3.9)
    final = watch(job)
    call("DELETE", "/admin/faults", admin=True)
    events = call("GET", f"/admin/jobs/{job}/events", admin=True)[1]["events"]
    print("event log (times in UTC):")
    for e in events:
        print(f"  {e['at'][11:19]} {e['kind']:<16} {e['to'] or '':<20} {e['worker_id'] or ''}")
    redelivered = [e for e in events if e["kind"] == "REDELIVERED"]
    if redelivered:
        t_re = datetime.fromisoformat(redelivered[-1]["at"].replace("Z", "+00:00"))
        if t_re.tzinfo is None:
            t_re = t_re.replace(tzinfo=timezone.utc)  # noqa: UP017
        print(f"recovery: another worker ({redelivered[-1]['worker_id']}) took over "
              f"{max((t_re - t_kill).total_seconds(), 0):.1f}s after the kill")
    print(f"job finished {(datetime.now(timezone.utc) - t_kill).total_seconds():.1f}s after the kill; "  # noqa: UP017
          f"status={final['status']}")
    print(f"Restart the killed worker with:  docker compose --profile obs up -d --scale worker={workers_before}")


def cmd_burst(urls: list[str]) -> None:
    jobs = [submit(u) for u in urls]
    print(f"submitted {len(jobs)} jobs; watching them drain ...")
    pending = set(jobs)
    while pending:
        rows = []
        for j in list(pending):
            _, s = call("GET", f"/jobs/{j}")
            rows.append(f"{j[:8]} {fmt(s)}")
            if s["status"] in TERMINAL:
                pending.discard(j)
        print(time.strftime("%H:%M:%S"), " | ".join(rows) if rows else "")
        time.sleep(3)
    print("all jobs finished. Check Grafana (docker compose --profile obs up -d): 'HTTP 429s' for llm stays 0.")


# ---------------------------------------------------------------------------- live cluster view
STAGE_LABEL = {"transcribe": "TRANSCRIBING", "summarize": "SUMMARIZING", "frames": "EXTRACTING_FRAMES",
               "publish": "PUBLISHING"}
ANSI = {"dim": "\033[2m", "bold": "\033[1m", "red": "\033[91m", "green": "\033[92m", "yellow": "\033[93m",
        "cyan": "\033[96m", "magenta": "\033[95m", "reset": "\033[0m"}
WORKER_FILTER = ["--filter", "label=com.docker.compose.service=worker"]


def _short_name(container: str) -> str:
    """video-notes-worker-3 -> worker-3"""
    i = container.rfind("worker-")
    return container[i:] if i >= 0 else container


def _local_time(ts: str | None) -> str:
    try:
        return datetime.fromisoformat(ts.replace("Z", "+00:00")).astimezone().strftime("%H:%M:%S")
    except (AttributeError, ValueError):
        return time.strftime("%H:%M:%S")


def _describe(rec: dict) -> tuple[str, str] | None:
    """One worker log record -> (colour, text), or None for noise."""
    ev, job = rec.get("event"), (rec.get("job_id") or "")[:8]
    stage = STAGE_LABEL.get(rec.get("stage"), rec.get("stage") or "")
    where = f"job {job}  {stage:<17}"
    if ev == "stage_started":
        if rec.get("redelivered"):
            return "yellow", f"{where} TOOK OVER: message redelivered by RabbitMQ after its worker died"
        if rec.get("claim") == "RESUMED":
            if rec.get("rl_attempt"):
                return "cyan", f"{where} picked up again after the wait (rate-limit retry {rec['rl_attempt']})"
            return "cyan", f"{where} picked up again (attempt {rec.get('attempt', 0) + 1})"
        return "cyan", f"{where} started"
    if ev == "stage_finished":
        nxt = STAGE_LABEL.get(rec.get("next_stage"), rec.get("next_stage"))
        return "dim", f"{where} done, saved, next: {nxt}"
    if ev == "retry_scheduled":
        reason, delay = rec.get("reason"), rec.get("delay_sec")
        if reason == "RATE_LIMITED":
            return "magenta", (f"{where} HTTP 429 from {rec.get('api')}: waiting {delay}s "
                               f"(rate-limit retry {rec.get('rl_attempt')})")
        if reason == "SELF_THROTTLED":
            return "magenta", (f"{where} shared {rec.get('api')} limit full: queued {delay}s, "
                               f"no request sent, no retry budget used")
        return "yellow", (f"{where} temporary error {rec.get('code')}: retry in {delay}s "
                          f"(attempt {rec.get('attempt')})")
    if ev == "job_completed":
        return "green", f"job {job}  {rec.get('status')}"
    if ev == "job_failed":
        return "red", f"job {job}  FAILED {rec.get('code')}: {str(rec.get('error'))[:80]}"
    if ev == "job_dead_lettered":
        return "red", f"job {job}  DEAD_LETTERED ({rec.get('code')}): moved to jobs.dlq"
    if ev == "message_dropped":
        return "dim", f"{where} message dropped ({rec.get('reason')}): job already finished or cancelled"
    if ev == "worker_ready":
        return "green", f"ready ({rec.get('worker_id')}), pulling from the queues"
    if ev == "worker_stopping":
        return "yellow", "SIGTERM: finishing its current stage, then exiting (graceful shutdown)"
    if rec.get("level") == "error":
        return "red", f"{ev}: {str(rec.get('error'))[:100]}"
    return None


def cmd_live() -> None:
    """Merge every worker's logs and container start/die events into one readable timeline."""
    import queue
    import threading

    if os.name == "nt":
        os.system("")  # enables ANSI colours in the Windows console
    lines: queue.Queue = queue.Queue()
    procs: list[subprocess.Popen] = []

    def spawn(args: list[str]) -> subprocess.Popen:
        p = subprocess.Popen(["docker", *args], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                             encoding="utf-8", errors="replace")
        procs.append(p)
        return p

    def follow(container: str) -> None:
        p = spawn(["logs", "-f", "--since", "1s", container])
        for raw in p.stdout:
            lines.put(("log", container, raw))

    def watch_events() -> None:
        p = spawn(["events", "--filter", "type=container", *WORKER_FILTER, "--filter", "event=start",
                   "--filter", "event=die", "--format",
                   "{{.Action}} {{.Actor.Attributes.name}} {{.Actor.Attributes.exitCode}}"])
        for raw in p.stdout:
            lines.put(("docker", None, raw))

    def start_follower(container: str) -> None:
        threading.Thread(target=follow, args=(container,), daemon=True).start()

    names = subprocess.run(["docker", "ps", *WORKER_FILTER, "--format", "{{.Names}}"], capture_output=True,
                           text=True).stdout.split()
    if not names:
        sys.exit("No worker containers are running. Start the stack first.")
    for n in names:
        start_follower(n)
    threading.Thread(target=watch_events, daemon=True).start()

    c = ANSI
    print(f"{c['bold']}Live view of {len(names)} workers: {', '.join(sorted(_short_name(n) for n in names))}"
          f"{c['reset']}   (Ctrl+C to stop)")

    def show(when: str, who: str, colour: str, text: str) -> None:
        print(f"{c['dim']}{when}{c['reset']}  {c['bold']}{who:<9}{c['reset']} {c[colour]}{text}{c['reset']}",
              flush=True)

    try:
        while True:
            kind, container, raw = lines.get()
            if kind == "docker":
                parts = raw.split()
                if len(parts) < 2:
                    continue
                action, name = parts[0], parts[1]
                who = _short_name(name)
                if action == "start":
                    show(time.strftime("%H:%M:%S"), who, "green", "container started")
                    start_follower(name)
                elif action == "die":
                    code = parts[2] if len(parts) > 2 else "?"
                    if code == "137":
                        show(time.strftime("%H:%M:%S"), who, "red",
                             "KILLED (SIGKILL, exit 137): no clean-up; its unacked message goes back to RabbitMQ")
                    else:
                        show(time.strftime("%H:%M:%S"), who, "yellow", f"container stopped (exit {code})")
                continue
            raw = raw.strip()
            start = raw.find("{")
            if start < 0:
                continue
            try:
                rec = json.loads(raw[start:])
            except json.JSONDecodeError:
                continue
            out = _describe(rec)
            if out:
                show(_local_time(rec.get("timestamp")), _short_name(container), *out)
    except KeyboardInterrupt:
        pass
    finally:
        for p in procs:
            p.terminate()


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("health")
    s = sub.add_parser("submit")
    s.add_argument("url")
    s.add_argument("--watch", action="store_true")
    s.add_argument("--fail-frames", default="")
    s.add_argument("--unavailable", action="store_true", help="simulate a private/unavailable video (DLQ demo)")
    sub.add_parser("watch").add_argument("job_id")
    sub.add_parser("events").add_argument("job_id")
    f = sub.add_parser("faults")
    f.add_argument("action", choices=["show", "set", "clear"])
    f.add_argument("pairs", nargs="*")
    sub.add_parser("crash").add_argument("url")
    sub.add_parser("burst").add_argument("urls", nargs="+")
    sub.add_parser("dlq")
    sub.add_parser("live")
    a = p.parse_args()

    if a.cmd == "health":
        status, data = call("GET", "/healthz")
        print(status, json.dumps(data, indent=2))
    elif a.cmd == "submit":
        debug = {}
        if a.fail_frames:
            debug["fail_frames"] = [int(x) for x in a.fail_frames.split(",") if x.strip()]
        if a.unavailable:
            debug["unavailable"] = True
        job = submit(a.url, debug or None)
        if a.watch:
            watch(job)
    elif a.cmd == "watch":
        watch(a.job_id)
    elif a.cmd == "events":
        _, ev = call("GET", f"/admin/jobs/{a.job_id}/events", admin=True)
        for e in ev.get("events", []):
            print(f"{e['at'][11:19]} {e['kind']:<16} {e['to'] or '':<24} {e['worker_id'] or '':<22} "
                  f"{json.dumps(e['detail']) if e['detail'] else ''}")
    elif a.cmd == "faults":
        if a.action == "show":
            print(call("GET", "/admin/faults", admin=True)[1])
        elif a.action == "clear":
            print(call("DELETE", "/admin/faults", admin=True)[1])
        else:
            body = dict(kv.split("=", 1) for kv in a.pairs)
            print(call("POST", "/admin/faults", body, admin=True)[1])
    elif a.cmd == "crash":
        cmd_crash(a.url)
    elif a.cmd == "burst":
        cmd_burst(a.urls)
    elif a.cmd == "dlq":
        print(json.dumps(call("GET", "/admin/dlq", admin=True)[1], indent=2))
    elif a.cmd == "live":
        cmd_live()


if __name__ == "__main__":
    main()

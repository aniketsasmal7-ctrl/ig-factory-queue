#!/usr/bin/env python3
"""
cloud_publisher.py - runs on GitHub Actions every 15 minutes (standard library only).

Reads queue.json and publishes every "pending" Reel whose scheduled_ist time has arrived
(compared in Asia/Kolkata time) through Composio's API:
  1. create a REELS container      (INSTAGRAM_POST_IG_USER_MEDIA)
  2. wait until status_code=FINISHED (INSTAGRAM_GET_POST_STATUS)
  3. publish it live                (INSTAGRAM_POST_IG_USER_MEDIA_PUBLISH)
  4. read it back for the permalink (INSTAGRAM_GET_IG_MEDIA)
and marks the item "published" in queue.json (the workflow commits the file back).

Modes (--mode):
  post    publish due Reels (default; used by the schedule)
  check   test the Composio connection, list Instagram connected-account ids, show the queue
  dryrun  run the whole flow with fake responses: no API calls, queue.json not changed

Environment:
  COMPOSIO_API_KEY               Composio project API key (required for post/check)
  COMPOSIO_CONNECTED_ACCOUNT_ID  Instagram connected-account id in Composio
  IG_USER_ID                     optional, defaults to @gtainsidertips
  QUEUE_PATH                     optional, defaults to queue.json next to this script
"""

import argparse
import json
import os
import random
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone

API = "https://backend.composio.dev/api/v3.1"
IST = timezone(timedelta(hours=5, minutes=30), "IST")
HERE = os.path.dirname(os.path.abspath(__file__))
QUEUE_PATH = os.environ.get("QUEUE_PATH") or os.path.join(HERE, "queue.json")
IG_USER_ID = os.environ.get("IG_USER_ID") or "29491675417162989"
MAX_LATE = timedelta(hours=12)        # never posted and older than this -> skipped, not posted late
MAX_ATTEMPTS = 3
POLL_EVERY_SECONDS = 10
POLL_LIMIT = timedelta(minutes=10)


def log(msg):
    print(f"[{datetime.now(IST):%Y-%m-%d %H:%M:%S} IST] {msg}", flush=True)


# ---------- caption rule: literal "#", never "%23" or any %XX ----------
def caption_problem(caption):
    if not caption or not caption.strip():
        return "caption is empty"
    if "%23" in caption:
        return 'contains "%23" (must be a literal "#")'
    if re.search(r"%[0-9A-Fa-f]{2}", caption):
        return "contains URL-encoded characters (%XX)"
    if not re.search(r"(^|\s)#\w", caption):
        return 'has no hashtags starting with "#"'
    return None


# ---------- queue file ----------
def load_queue():
    with open(QUEUE_PATH, encoding="utf-8-sig") as f:
        q = json.load(f)
    if isinstance(q, list):
        q = {"items": q}
    q.setdefault("items", [])
    return q


def save_queue(q):
    tmp = QUEUE_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(q, f, ensure_ascii=False, indent=2)   # keeps "#" and "&" literal
        f.write("\n")
    os.replace(tmp, QUEUE_PATH)


def parse_when(value):
    text = str(value).strip().replace("Z", "+00:00")
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:              # no offset written -> treat as IST
        dt = dt.replace(tzinfo=IST)
    return dt.astimezone(IST)


def now_utc():
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def find_value(obj, key):
    """Find a key anywhere in a nested response (Composio may wrap data differently)."""
    if isinstance(obj, dict):
        if obj.get(key) not in (None, ""):
            return obj[key]
        for v in obj.values():
            r = find_value(v, key)
            if r not in (None, ""):
                return r
    elif isinstance(obj, list):
        for v in obj:
            r = find_value(v, key)
            if r not in (None, ""):
                return r
    return None


# ---------- Composio ----------
class Composio:
    def __init__(self, api_key, account_id, dry=False):
        self.api_key = api_key
        self.account_id = account_id
        self.dry = dry
        self._fake_status_calls = 0
        self.last_caption = ""
        self.user_id = os.environ.get("COMPOSIO_USER_ID", "").strip()   # looked up automatically if empty

    def resolve_user_id(self):
        """Composio needs the connection's user_id along with connected_account_id."""
        if self.user_id or self.dry:
            return
        for a in self.instagram_accounts():
            if a.get("id") == self.account_id:
                self.user_id = str(a.get("user_id") or "")
                break
        if not self.user_id:
            raise RuntimeError("couldn't find the user_id for COMPOSIO_CONNECTED_ACCOUNT_ID "
                               "(is the id right, and from the same project as the API key?)")

    def request(self, method, path, body=None):
        data = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
        req = urllib.request.Request(
            API + path,
            data=data,
            method=method,
            headers={
                "x-api-key": self.api_key,
                "Content-Type": "application/json; charset=utf-8",
                "Accept": "application/json",
                "User-Agent": "ig-factory-cloud-publisher/1.0",
            },
        )
        try:
            with urllib.request.urlopen(req, timeout=120) as r:
                raw = r.read().decode("utf-8")
                return json.loads(raw) if raw.strip() else {}
        except urllib.error.HTTPError as e:
            detail = e.read().decode("utf-8", "replace")[:800]
            raise RuntimeError(f"Composio {method} {path} -> HTTP {e.code}: {detail}") from None
        except urllib.error.URLError as e:
            raise RuntimeError(f"Composio {method} {path} -> network error: {e.reason}") from None

    def tool(self, slug, arguments):
        if self.dry:
            return self._fake(slug, arguments)
        self.resolve_user_id()
        out = self.request("POST", f"/tools/execute/{slug}",
                           {"connected_account_id": self.account_id, "user_id": self.user_id,
                            "arguments": arguments})
        if not out.get("successful"):
            raise RuntimeError(f"{slug} failed: {json.dumps(out.get('error'), ensure_ascii=False)[:800]}")
        return out.get("data") or {}

    def instagram_accounts(self):
        out = self.request("GET", "/connected_accounts?toolkit_slugs=instagram&limit=50")
        items = out.get("items") or []
        return [a for a in items if ((a.get("toolkit") or {}).get("slug") or "").lower() == "instagram"]

    def _fake(self, slug, arguments):
        if slug == "INSTAGRAM_POST_IG_USER_MEDIA":
            return {"id": f"dry_container_{random.randint(1000, 9999)}"}
        if slug == "INSTAGRAM_GET_POST_STATUS":
            self._fake_status_calls += 1
            return {"status_code": "IN_PROGRESS" if self._fake_status_calls % 2 else "FINISHED"}
        if slug == "INSTAGRAM_POST_IG_USER_MEDIA_PUBLISH":
            return {"id": f"dry_media_{random.randint(1000, 9999)}"}
        if slug == "INSTAGRAM_GET_IG_MEDIA":
            return {"id": arguments.get("ig_media_id"), "caption": self.last_caption,
                    "permalink": "https://www.instagram.com/reel/DRYRUN/"}
        return {}


# ---------- publish one item ----------
def publish_item(c, item, save):
    caption = str(item.get("caption") or "")
    problem = caption_problem(caption)
    if problem:
        raise RuntimeError(f"caption check failed: {problem}")
    c.last_caption = caption

    creation_id = item.get("creation_id")          # reuse a container from an earlier attempt
    if not creation_id:
        created = c.tool("INSTAGRAM_POST_IG_USER_MEDIA", {
            "ig_user_id": IG_USER_ID,
            "media_type": "REELS",
            "video_url": str(item["video_url"]),
            "caption": caption,                    # literal "#" - never encoded
            "share_to_feed": True,
        })
        creation_id = str(find_value(created, "id") or "")
        if not creation_id:
            raise RuntimeError("container created but no id returned")
        item["creation_id"] = creation_id
        save()
        log(f"  container {creation_id} created")

    deadline = datetime.now(timezone.utc) + POLL_LIMIT
    while True:
        st = c.tool("INSTAGRAM_GET_POST_STATUS", {"creation_id": creation_id})
        code = str(find_value(st, "status_code") or find_value(st, "status") or "")
        log(f"  status_code: {code or '?'}")
        if code == "FINISHED":
            break
        if code in ("ERROR", "EXPIRED"):
            item.pop("creation_id", None)
            raise RuntimeError(f"container status {code}")
        if datetime.now(timezone.utc) > deadline:
            raise RuntimeError("container did not reach FINISHED within 10 minutes")
        if not c.dry:
            time.sleep(POLL_EVERY_SECONDS)

    pub = c.tool("INSTAGRAM_POST_IG_USER_MEDIA_PUBLISH",
                 {"ig_user_id": IG_USER_ID, "creation_id": creation_id, "max_wait_seconds": 60})
    media_id = str(find_value(pub, "id") or "")
    if not media_id:
        raise RuntimeError("publish returned no media id")
    item["status"] = "published"
    item["media_id"] = media_id
    item["published_utc"] = now_utc()
    item.pop("last_error", None)
    save()
    log(f"  PUBLISHED media {media_id}")

    try:
        media = c.tool("INSTAGRAM_GET_IG_MEDIA", {"ig_media_id": media_id, "fields": "id,caption,permalink"})
        link = find_value(media, "permalink")
        if link:
            item["permalink"] = link
            log(f"  {link}")
        live = find_value(media, "caption")
        if live and live != caption:
            log(f"  WARNING: live caption differs from queued caption: {live!r}")
        save()
    except Exception as e:  # already published; just couldn't read it back
        log(f"  (published, but couldn't read it back: {e})")


# ---------- modes ----------
def run_check(c, queue):
    accounts = c.instagram_accounts()
    if not accounts:
        log("No Instagram connected accounts found for this API key. Make sure the key is from the "
            "same Composio project as your Instagram connection.")
    for a in accounts:
        log(f"Instagram account id: {a.get('id')}  status: {a.get('status')}  user_id: {a.get('user_id')}")
    if not c.account_id:
        log("COMPOSIO_CONNECTED_ACCOUNT_ID is not set yet. Copy the id above into that secret.")
    else:
        ids = [a.get("id") for a in accounts]
        if ids and c.account_id not in ids:
            log(f"WARNING: COMPOSIO_CONNECTED_ACCOUNT_ID ({c.account_id}) is not in the list above.")
        limit = c.tool("INSTAGRAM_GET_IG_USER_CONTENT_PUBLISHING_LIMIT", {"ig_user_id": IG_USER_ID})
        log("Connection works. Publishing limit: " + json.dumps(limit, ensure_ascii=False)[:300])
    for it in queue["items"]:
        bad = caption_problem(str(it.get("caption") or ""))
        log(f"  {it.get('status', '?'):<13} {it.get('scheduled_ist')}  {it.get('file') or it.get('id')}"
            + (f"  <- caption problem: {bad}" if bad else ""))
    return 0


def run_publish(c, queue, dry):
    save = (lambda: None) if dry else (lambda: save_queue(queue))
    now = datetime.now(IST)
    posted = errors = 0
    for item in queue["items"]:
        if item.get("status") != "pending":
            continue
        try:
            when = parse_when(item["scheduled_ist"])
        except Exception as e:
            log(f"{item.get('id')}: bad scheduled_ist ({e}), skipped")
            continue
        if when > now:
            continue
        if now - when > MAX_LATE:
            item["status"] = "skipped_late"
            save()
            log(f"{item.get('id')}: more than 12h overdue, skipped")
            continue

        log(f"{item.get('id')}: due at {when:%Y-%m-%d %H:%M} IST, publishing...")
        try:
            publish_item(c, item, save)
            posted += 1
        except Exception as e:
            errors += 1
            item["attempts"] = int(item.get("attempts") or 0) + 1
            item["last_error"] = str(e)[:500]
            if item["attempts"] >= MAX_ATTEMPTS:
                item["status"] = "failed"
            save()
            log(f"  FAILED (attempt {item['attempts']} of {MAX_ATTEMPTS}): {e}")

    nxt = next_pending(queue)
    log(f"Done: {posted} published, {errors} error(s). "
        + (f"Next: {nxt[1].get('id')} at {nxt[0]:%Y-%m-%d %H:%M} IST" if nxt else "Nothing left pending."))
    return 1 if errors else 0


def next_pending(queue):
    """(time, item) of the earliest pending item, or None."""
    best = None
    for it in queue["items"]:
        if it.get("status") != "pending":
            continue
        try:
            when = parse_when(it["scheduled_ist"])
        except Exception:
            continue
        if best is None or when < best[0]:
            best = (when, it)
    return best


def git(*args):
    r = subprocess.run(["git", *args], capture_output=True, text=True, cwd=HERE)
    if r.returncode != 0:
        log(f"  git {' '.join(args)} failed: {(r.stderr or r.stdout).strip()[:300]}")
    return r.returncode == 0


def commit_queue():
    """Save queue.json back to the repo right away, so progress survives even if the run stops."""
    if subprocess.run(["git", "diff", "--quiet", "--", "queue.json"], cwd=HERE).returncode == 0:
        return
    git("config", "user.name", "github-actions[bot]")
    git("config", "user.email", "41898282+github-actions[bot]@users.noreply.github.com")
    if git("add", "queue.json") and git("commit", "-m", "Update queue.json status"):
        if git("pull", "--rebase") and git("push"):
            log("  queue.json saved to GitHub")


def set_output(name, value):
    path = os.environ.get("GITHUB_OUTPUT")
    if path:
        with open(path, "a", encoding="utf-8") as f:
            f.write(f"{name}={value}\n")


def run_watch(c, queue, minutes):
    """Stay awake and publish each Reel at its time, so posting doesn't depend on GitHub's timer.
    Before the time limit, ask the workflow to start a fresh run (relaunch=true) if Reels are left."""
    deadline = datetime.now(IST) + timedelta(minutes=minutes)
    had_errors = False
    while True:
        if run_publish(c, queue, False):
            had_errors = True
        commit_queue()
        nxt = next_pending(queue)
        if not nxt:
            log("All Reels done. Stopping.")
            set_output("relaunch", "false")
            return 1 if had_errors else 0
        when, item = nxt
        now = datetime.now(IST)
        if when <= now:                       # still due = it just failed; retry in 5 minutes
            when = now + timedelta(minutes=5)
        if when > deadline:
            log(f"Next Reel ({item.get('id')}) is at {nxt[0]:%Y-%m-%d %H:%M} IST, after this run's time limit. "
                "Handing over to a fresh run.")
            set_output("relaunch", "true")
            return 1 if had_errors else 0
        log(f"Waiting until {when:%Y-%m-%d %H:%M} IST for {item.get('id')}...")
        while datetime.now(IST) < when:
            time.sleep(min(60, max(1, (when - datetime.now(IST)).total_seconds())))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["post", "check", "dryrun"], default="post")
    ap.add_argument("--watch", type=int, default=0,
                    help="post mode: stay running up to this many minutes, publishing each Reel at its time")
    opts = ap.parse_args()
    mode = opts.mode
    dry = mode == "dryrun"

    api_key = os.environ.get("COMPOSIO_API_KEY", "").strip()
    account = os.environ.get("COMPOSIO_CONNECTED_ACCOUNT_ID", "").strip()
    if not dry and not api_key:
        log("ERROR: the COMPOSIO_API_KEY secret is not set.")
        return 1

    queue = load_queue()
    log(f"Mode: {mode}. Queue: {len(queue['items'])} item(s), "
        f"{sum(1 for i in queue['items'] if i.get('status') == 'pending')} pending.")
    c = Composio(api_key, account or ("dry_account" if dry else ""), dry=dry)

    if mode == "check":
        return run_check(c, queue)

    if not c.account_id:
        log("ERROR: the COMPOSIO_CONNECTED_ACCOUNT_ID secret is not set. Run the workflow in 'check' mode to find it.")
        return 1
    if mode == "post" and opts.watch > 0:
        return run_watch(c, queue, opts.watch)
    return run_publish(c, queue, dry)


if __name__ == "__main__":
    sys.exit(main())

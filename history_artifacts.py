"""Preflight recovery and preparation of state-only GitHub Actions backups."""
from contextvars import ContextVar
from copy import deepcopy
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import json
from hashlib import sha256
from io import BytesIO
import os
from pathlib import Path
import re
import sys
from tempfile import TemporaryDirectory
from time import monotonic, sleep
from zipfile import BadZipFile, ZipFile

import requests
from urllib3.exceptions import ProtocolError, ReadTimeoutError

from state_storage import StateError, DELIVERY_METHODS, PLATFORM_EVENTS, PLATFORM_ISSUES, decode, encode, validate_update
from state_sync import BRANCH, FILES, MODES, WORKFLOW, Sync, SyncError, production_context, same

# Last change to schedule.yml on main before history-v1. Subsequent state-only
# commits keep this revision. A later rollback of the YAML must not qualify.
LEGACY_WORKFLOW_REVISION = "59aa573c3e731a7c552a2019fb8d1f4d556439aa"
NAME = "publication-history-v1"
LIMIT = 4 * 1024 * 1024
TITLES = {f"history-v1 {BRANCH} {mode}": mode for mode in MODES}
TEST_TITLES = {f"history-v1 {BRANCH} check"} | {
    f"history-v1 {BRANCH} {prefix}{mode}"
    for prefix in ("test-", "test-viber-")
    for mode in ("today", "tomorrow", "both", "dual", "reminder", "restore-reminder", "emergency")
}
WAITING = {"queued", "pending", "waiting", "requested"}
CHECK = "Check publication history"
GROUPS = ("Check electricity schedules | 3.1", "Check electricity schedules | 5.1")
EARLY = "Finish early reminders"
PREPARE = "Prepare publication backup"
UPLOAD = "Upload publication backup"
SAVE = "Save publication history"
# A failed preflight adds one Jobs request to the next cycle. Allow the
# existing five-page window, leaving 30 s of Sync's deadline for recovery.
READ_SECONDS = 60
MAX_GETS = 520


class Incomplete(SyncError):
    """A new read-only snapshot may resolve the ambiguity."""


def evidence(ok, code):
    if not ok:
        raise Incomplete(code)
# Only structured fields of the bot may cross the artifact boundary.
FIELDS = set("""delivery_method _emergency_method _admin_methods _official _viber _emergency _reminders _restore_reminders _schedule_publications
_delivery_limits _delivery_pending _monitor_watchdog _lapka_watchdog slots date source updated
off_minutes sent_at dual_preview status at telegram admin viber version attempts next expires
since last_alert_at recovered_at last_recovery_attempt_at reported_via emergency""".split())
FIELDS.update("""_platform_watchdog telegram_channel viber_channel admin_telegram admin_viber
issue failures cycle alerted checked attempt via recovering""".split())
FIELDS.update("admin:" + event for event in PLATFORM_EVENTS)
KEY = re.compile(r"(?:(?:schedule|start|restore):)?[0-9]{4}-[0-9]{2}-[0-9]{2}(?:T[0-9]{2}:[0-9]{2})?|admin:(?:monitor|lapka)(?:-recovery)?")
STAMP = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}(?:T[0-9]{2}:[0-9]{2}(?::[0-9]{2}(?:[.][0-9]{1,6})?(?:Z|[+-][0-9]{2}:[0-9]{2}))?)?")


# One summary per CLI command. Never retain URLs, response bodies or raw exceptions.
_trace = ContextVar("history_trace", default=None)
_STATUSES = {"completed", "in_progress", "queued", "pending", "waiting", "requested"}


def number(value):
    if type(value) is int and 0 <= value < 10**20:
        return value
    if isinstance(value, str) and re.fullmatch("[0-9]{1,20}", value):
        return int(value)
    return None


def observe_run(trace, run):
    if not isinstance(run, dict):
        return
    status = run.get("status")
    trace.update(other_id=number(run.get("id")), other_number=number(run.get("run_number")),
                 status=status if isinstance(status, str) and status in _STATUSES else "other",
                 age_s=None)
    try:
        created = datetime.fromisoformat(run.get("created_at"))
        trace["age_s"] = int((datetime.now(timezone.utc) - created).total_seconds())
    except (ValueError, TypeError, OverflowError):
        pass


def request(operation, url, *, client=requests, **kwargs):
    trace = _trace.get()
    start = monotonic()
    if trace is not None:
        if "read_until" in trace:
            remaining = trace["read_until"] - start
            check(remaining > 0.5 and trace["gets"] < MAX_GETS, "READ_BUDGET")
            trace["gets"] += 1
            kwargs["timeout"] = min(remaining, 6)
        trace.update(api=operation, http=None, request_id=None, remaining=None, retry_after=None)
    try:
        response = client.get(url, **kwargs)
        if trace is not None:
            headers = response.headers
            rid = headers.get("X-GitHub-Request-Id")
            if isinstance(rid, str) and re.fullmatch(r"[0-9A-Fa-f]{1,16}(:[0-9A-Fa-f]{1,16}){4}", rid):
                trace["request_id"] = rid
            trace.update(http=number(response.status_code),
                         remaining=number(headers.get("X-RateLimit-Remaining")),
                         retry_after=number(headers.get("Retry-After")))
        if response.status_code in (429, 500, 502, 503, 504):
            value = response.headers.get("Retry-After")
            if value is not None and number(value) is None:
                try:
                    delay = parsedate_to_datetime(value) - datetime.now(timezone.utc)
                except (ValueError, TypeError, OverflowError):
                    raise SyncError("HTTP_RETRY_AFTER") from None
                if trace is not None:
                    trace["retry_after"] = max(0, int(delay.total_seconds()) + 1)
            response.close()
            raise Incomplete("HTTP_GET")
        return response
    finally:
        if trace is not None:
            trace["api_ms"] = int((monotonic() - start) * 1000)


def failure_code(error, trace):
    if isinstance(error, (SyncError, StateError)):
        code = str(error).partition(" ")[0]
        return code if re.fullmatch("[A-Z_]{2,40}", code) else "UNEXPECTED"
    if isinstance(error, (requests.Timeout, ReadTimeoutError)):
        return "HTTP_TIMEOUT"
    if isinstance(error, requests.exceptions.JSONDecodeError):
        return "HTTP_JSON"
    if isinstance(error, (requests.RequestException, ProtocolError)):
        return "HTTP_NETWORK"
    if isinstance(error, BadZipFile):
        return "ZIP_INVALID"
    if isinstance(error, (KeyError, TypeError, IndexError, AttributeError)):
        return trace.get("stage", "CONTEXT") + "_FORMAT"
    return "IO" if isinstance(error, OSError) else "UNEXPECTED"


def check(ok, code):
    if not ok:
        raise SyncError(f"{code} Перевірка походження або цілісності історії не пройдена")


def digest(raw):
    return sha256(raw).hexdigest()


def allowed(value):
    if type(value) is list:
        return len(value) == 48 and all(type(x) is int and x in (0, 1) for x in value)
    if isinstance(value, str):
        return value in (*DELIVERY_METHODS, "sent", "suppressed", "telegram", "viber", "github", "official", *PLATFORM_ISSUES) or bool(STAMP.fullmatch(value))
    return value is None or type(value) in (int, float, bool)


def delta(before, after):
    # Keep unknown extensions in Git. Never package arbitrary text (including watchdog reasons).
    edits = []
    def walk(old, new, path):
        for key in sorted(old.keys() | new.keys()):
            if key not in FIELDS and not KEY.fullmatch(key):
                continue
            target = path + [key]
            if key not in new:
                edits.append([target])
            elif key in old and same(old[key], new[key]):
                continue
            elif isinstance(new[key], dict):
                child = old.get(key, {})
                check(isinstance(child, dict), "DELTA_OBJECT")
                walk(child, new[key], target)
            else:
                check(allowed(new[key]), "DELTA_VALUE")
                edits.append([target, new[key]])
    walk(before, after, [])
    return edits


def apply_delta(base, edits):
    result = deepcopy(base)
    check(isinstance(edits, list), "EDITS")
    for edit in edits:
        check(isinstance(edit, list) and len(edit) in (1, 2), "EDIT")
        path = edit[0]
        check(isinstance(path, list) and 0 < len(path) <= 8, "PATH")
        obj = result
        for key in path[:-1]:
            obj = obj.setdefault(key, {})
        if len(edit) == 1:
            del obj[path[-1]]
        else:
            obj[path[-1]] = edit[1]
    validate_update(base, result)
    check(same(delta(base, result), edits), "CANONICAL")
    return result


def prepare(sync, folder, env):
    production_context(env)
    check(re.fullmatch("[0-9a-f]{40}", env["GITHUB_SHA"]), "HEAD")
    folder.mkdir(exist_ok=False)
    files = {}
    for name, (base, local) in sync.changes().items():
        edits = delta(base, local)
        if not edits:
            continue
        apply_delta(base, edits)
        raw = encode(edits)
        (folder / name).write_bytes(raw)
        files[name] = {"base": digest(encode(base)), "edits": digest(raw)}
    if not files:
        return False
    manifest = dict(schema=1, repository=int(env["GITHUB_REPOSITORY_ID"]),
                    run=int(env["GITHUB_RUN_ID"]), attempt=1, branch=BRANCH,
                    mode=env["RUN_MODE"], head=env["GITHUB_SHA"],
                    base=sync.oid("rev-parse", "HEAD"), files=files)
    (folder / "manifest.json").write_bytes(encode(manifest))
    return True


def verify(sync, raw, artifact, run, repo_id):
    check(len(raw) <= LIMIT, "RAW_SIZE")
    check(artifact["name"] == NAME, "NAME")
    check(artifact["expired"] is False, "EXPIRED")
    check(artifact["digest"] == "sha256:" + digest(raw), "DIGEST")
    origin = artifact["workflow_run"]
    check(origin["id"] == run["id"], "ORIGIN_RUN")
    check(origin["head_branch"] == "main", "ORIGIN_BRANCH")
    check(origin["head_sha"] == run["head_sha"], "ORIGIN_HEAD")
    check(origin["repository_id"] == origin["head_repository_id"] == repo_id, "ORIGIN_REPO")
    with ZipFile(BytesIO(raw)) as archive:
        names = archive.namelist()
        check(len(names) == len(set(names)), "ZIP_DUPLICATE")
        check(set(names) <= {*FILES, "manifest.json"}, "ZIP_NAMES")
        check(sum(i.file_size for i in archive.infolist()) <= LIMIT, "ZIP_SIZE")
        if _trace.get() is not None:
            _trace.get()["stage"] = "MANIFEST"
        manifest = decode(archive.read("manifest.json"))
        files = manifest["files"]
        check(files, "FILES_EMPTY")
        check(set(names) == {*files, "manifest.json"}, "FILES_SET")
        check(set(files) <= set(FILES), "FILES_NAME")
        check(manifest["schema"] == 1, "SCHEMA")
        check(manifest["repository"] == repo_id, "MANIFEST_REPO")
        check(manifest["run"] == run["id"], "MANIFEST_RUN")
        check(manifest["attempt"] == 1, "MANIFEST_ATTEMPT")
        check(manifest["branch"] == BRANCH, "MANIFEST_BRANCH")
        check(manifest["head"] == run["head_sha"], "MANIFEST_HEAD")
        check(manifest["mode"] == TITLES[run["display_title"]], "MANIFEST_MODE")
        base_sha = manifest["base"]
        check(re.fullmatch("[0-9a-f]{40}", base_sha), "BASE")
        sync.git("merge-base", "--is-ancestor", base_sha, "HEAD")
        changes = {}
        for name, hashes in files.items():
            before = decode(sync.git("cat-file", "blob", base_sha + ":" + name))
            payload = archive.read(name)
            expected = {"base": digest(encode(before)), "edits": digest(payload)}
            check(isinstance(hashes, dict) and hashes.keys() == expected.keys(), "HASH_FIELDS")
            check(hashes["base"] == expected["base"], "HASH_BASE")
            check(hashes["edits"] == expected["edits"], "HASH_EDITS")
            if _trace.get() is not None:
                _trace.get()["stage"] = "DELTA"
            changes[name] = before, apply_delta(before, decode(payload))
        return changes


class Actions:
    def __init__(self, env, client=requests):
        self.client = client
        self.url = "https://api.github.com/repos/" + production_context(env) + "/actions/"
        self.headers = {"Authorization": "Bearer " + env["GH_TOKEN"], "Accept": "application/vnd.github+json"}

    def get(self, path):
        operation = ("runs" if path.startswith("workflows/") else "jobs" if path.endswith("/jobs")
                     else "artifacts" if path.endswith("/artifacts") else "run")
        response = request(operation, self.url + path, client=self.client, headers=self.headers,
                           timeout=10, allow_redirects=False)
        check(response.status_code == 200, "HTTP_GET")
        return response.json()

    def download(self, artifact_id):
        check(type(artifact_id) is int, "ARTIFACT_ID")
        response = request("redirect", self.url + f"artifacts/{artifact_id}/zip", headers=self.headers,
                           timeout=10, allow_redirects=False)
        check(response.status_code == 302, "HTTP_REDIRECT")
        url = response.headers["Location"]
        check(url.startswith("https://"), "HTTPS")
        # Never forward the repository token to the signed storage URL.
        with request("storage", url, timeout=15, stream=True, allow_redirects=False) as download:
            check(download.status_code == 200, "HTTP_STORAGE")
            raw = download.raw.read(LIMIT + 1)
            check(len(raw) <= LIMIT, "SIZE")
            return raw


def timestamp(value):
    try:
        result = datetime.fromisoformat(value)
    except (ValueError, TypeError, OverflowError):
        raise Incomplete("TIME_FORMAT") from None
    evidence(result.tzinfo is not None, "TIME_FORMAT")
    return result


def origin(run, repo_id, workflow_id):
    check(run["head_branch"] == "main", "RUN_BRANCH")
    check(run["event"] == "workflow_dispatch", "RUN_EVENT")
    check(run["path"].split("@")[0] == WORKFLOW and run["workflow_id"] == workflow_id, "RUN_PATH")
    check(run["repository"]["id"] == run["head_repository"]["id"] == repo_id, "RUN_REPO")
    check(re.fullmatch("[0-9a-f]{40}", run["head_sha"]), "RUN_HEAD")
    evidence(type(run["run_attempt"]) is int and run["run_attempt"] > 0, "RUN_ATTEMPT")
    evidence(timestamp(run["created_at"]) <= timestamp(run["updated_at"]), "RUN_TIME")


def collection(response, key):
    items = response[key]
    evidence(isinstance(items, list) and type(response["total_count"]) is int
             and response["total_count"] == len(items), key.upper() + "_COUNT")
    return items


def first_jobs(api, run, trace):
    trace["stage"] = "JOBS"
    jobs = collection(api.get(f"runs/{run['id']}/attempts/1/jobs"), "jobs")
    trace["jobs"] += len(jobs)
    for job in jobs:
        check(job["run_id"] == run["id"] and job["head_sha"] == run["head_sha"]
              and job["run_attempt"] == 1, "JOB_ORIGIN")
    evidence(len({job["name"] for job in jobs}) == len(jobs), "JOBS_MULTIPLE")
    return jobs


def before_delivery(sync, api, run, trace, repo_id, workflow_id):
    # A queued workflow can still have its default title. Require independent
    # first-attempt evidence and the same serialized workflow as this checkout.
    evidence(run["run_attempt"] == 1 and run["conclusion"] is None, "QUEUE_ATTEMPT")
    sha = run["head_sha"]
    sync.git("merge-base", "--is-ancestor", sha, "HEAD")
    check(sync.oid("rev-parse", sha + ":" + WORKFLOW) ==
          sync.oid("rev-parse", "HEAD:" + WORKFLOW), "QUEUE_REVISION")
    jobs = first_jobs(api, run, trace)
    evidence(all(j["steps"] == [] and (
        (j["status"] in WAITING and j["conclusion"] is None)
        or (j["name"] != "publish" and j["status"] == "completed" and j["conclusion"] == "skipped")
    ) for j in jobs), "QUEUE_JOBS")
    trace["stage"] = "RUNS"
    detail = api.get(f"runs/{run['id']}")
    origin(detail, repo_id, workflow_id)
    evidence(all(detail[k] == run[k] for k in ("id", "run_number", "head_sha", "run_attempt",
                                               "created_at", "conclusion", "display_title"))
             and detail["status"] in WAITING, "QUEUE_CHANGED")
    trace["waiting"] = trace.get("waiting", 0) + 1


def publication(api, run, trace):
    jobs = first_jobs(api, run, trace)
    if not jobs and run["conclusion"] == "cancelled" and run["run_attempt"] == 1:
        # Only a surrounding serialized job can prove this run never started.
        return timestamp(run["created_at"]), timestamp(run["updated_at"]), "empty_cancel"
    matches = [job for job in jobs if job["name"] == "publish"]
    evidence(len(matches) == 1, "JOBS_MULTIPLE" if matches else "JOBS_MISSING")
    evidence(all(j["status"] == "completed" and j["conclusion"] == "skipped"
                 for j in jobs if j["name"] != "publish"), "JOBS_INCOMPLETE")
    job = matches[0]
    evidence(job["status"] == "completed" and job["conclusion"] in
             ("success", "failure", "cancelled", "timed_out"), "JOB_STATUS")
    start, end = timestamp(job["started_at"]), timestamp(job["completed_at"])
    evidence(timestamp(run["created_at"]) <= start <= end <= timestamp(run["updated_at"]), "JOB_TIME")
    steps = job["steps"]
    evidence(isinstance(steps, list) and steps, "STEPS_EMPTY")
    statuses = {}
    required = (CHECK, *GROUPS, EARLY, PREPARE, UPLOAD, SAVE)
    for step in steps:
        name = step["name"]
        if name not in required:
            continue
        evidence(name not in statuses and step["status"] == "completed"
                 and step["conclusion"] in ("success", "failure", "cancelled", "skipped"), "STEP_STATUS")
        statuses[name] = step["conclusion"]
    core = (CHECK, *GROUPS, EARLY, SAVE)
    evidence(tuple(k for k in statuses if k in core) == core, "STEPS_INCOMPLETE")
    attempted = any(statuses[name] != "skipped" for name in (*GROUPS, EARLY))
    if not attempted:
        evidence(all(statuses.get(name, "skipped") == "skipped" for name in (PREPARE, UPLOAD, SAVE)), "STEP_CONFLICT")
        # A successful recovery deliberately skips both groups. It cannot by
        # itself prove that any earlier delivery has been saved.
        if statuses[CHECK] == "success" and job["conclusion"] == "success":
            return start, end, "restored"
        evidence(job["conclusion"] != "success", "STEP_CONFLICT")
        return start, end, "skip"
    check(statuses[CHECK] == "success", "CHECK_FAILED")
    check(any(statuses[name] == "success" for name in GROUPS)
          and all(statuses[name] in ("success", "skipped") for name in (*GROUPS, EARLY)),
          "DELIVERY_UNCERTAIN")
    if statuses[SAVE] == "success":
        return start, end, "saved"
    check(statuses.get(PREPARE) == "success", "PREPARE_FAILED")
    check(statuses.get(UPLOAD) == "success", "UPLOAD_FAILED")
    check(tuple(statuses) == required, "STEP_CONFLICT")
    return start, end, "backup"


def read_backup(sync, api, run, trace, repo_id):
    trace["stage"] = "ARTIFACTS"
    items = collection(api.get(f"runs/{run['id']}/artifacts"), "artifacts")
    candidates = [a for a in items if a["name"] == NAME]
    evidence(len(candidates) == 1, "BACKUP_MULTIPLE" if candidates else "BACKUP_MISSING")
    artifact = candidates[0]
    check(not artifact["expired"], "BACKUP_EXPIRED")
    check(artifact["size_in_bytes"] <= LIMIT, "BACKUP_SIZE")
    check(artifact["workflow_run"]["id"] == run["id"], "BACKUP_RUN")
    check(artifact["workflow_run"]["head_branch"] == "main", "BACKUP_BRANCH")
    trace["stage"] = "ARCHIVE"
    return verify(sync, api.download(artifact["id"]), artifact, run, repo_id)


def snapshot(sync, api, env, trace):
    repo_id, current_id = int(env["GITHUB_REPOSITORY_ID"]), int(env["GITHUB_RUN_ID"])
    prefix = "workflows/schedule.yml/runs?branch=main&event=workflow_dispatch&per_page=100&page="
    seen, pages = set(), []
    ancestors, occupied, cancellations = set(), [], []
    boundary = pending = restored = None
    previous_number = total = None
    for page in range(1, 6):
        trace.update(page=page, stage="RUNS")
        response = api.get(prefix + str(page))
        runs = response["workflow_runs"]
        if page == 1:
            total = response["total_count"]
        evidence(type(total) is int and total == response["total_count"] and isinstance(runs, list)
                 and len(runs) == min(100, total - len(seen)), "PAGE_COUNT")
        pages.append(response)
        for run in runs:
            evidence(type(run["id"]) is int and run["id"] > 0 and run["id"] not in seen, "DUPLICATE_RUN")
            seen.add(run["id"])
        if page == 1:
            current = next((r for r in runs if r["id"] == current_id), None)
            evidence(current is not None, "CURRENT")
            workflow_id = current["workflow_id"]
            check(type(workflow_id) is int and workflow_id > 0 and current["run_attempt"] == 1
                  and current["head_sha"] == env["GITHUB_SHA"]
                  and current["run_number"] == int(env["GITHUB_RUN_NUMBER"]), "CURRENT_ORIGIN")
            evidence(current["status"] == "in_progress" and current["conclusion"] is None, "CURRENT_STATUS")
            evidence(TITLES.get(current["display_title"]) == env["RUN_MODE"], "MODE")
            sync.git("merge-base", "--is-ancestor", current["head_sha"], "HEAD")
            ancestors.add(current["head_sha"])
            if "JOB_STARTED_AT" in env:
                occupied.append((datetime.fromtimestamp(int(env["JOB_STARTED_AT"]), timezone.utc),
                                 datetime.now(timezone.utc), current["head_sha"]))
        for run in runs:
            trace["stage"] = "RUNS"
            n = run["run_number"]
            evidence(type(n) is int and n > 0 and (previous_number is None or n < previous_number), "PAGE_ORDER")
            if boundary is None:
                evidence(previous_number is None or n == previous_number - 1, "PAGE_GAP")
            previous_number = n
            # An older dispatch can finish later. Inspect the entire retrieved
            # page for activity since the actual publish, including reruns.
            if boundary and timestamp(run["updated_at"]) < boundary[0] and run["status"] == "completed":
                continue
            observe_run(trace, run)
            origin(run, repo_id, workflow_id)
            if run["id"] == current_id:
                trace["found_current"] = True
                continue
            title = run["display_title"]
            if title in TEST_TITLES:
                continue
            evidence(title in TITLES or title == "Svitlo Volyn", "RUN_TITLE")
            if run["status"] in WAITING:
                before_delivery(sync, api, run, trace, repo_id, workflow_id)
                continue
            # A late dispatch exits nonzero. Its skipped delivery steps are
            # examined on subsequent runs, never treated as a saved boundary.
            cancelled = run["status"] == "completed" and run["conclusion"] == "cancelled"
            evidence(trace["found_current"] or cancelled, "COMPLETED_BEFORE_CURRENT"
                     if run["status"] == "completed" else "BEFORE_CURRENT")
            evidence(run["status"] == "completed", "IN_PROGRESS" if run["status"] == "in_progress" else "STATUS")
            evidence(run["conclusion"] in ("success", "failure", "cancelled", "timed_out"), "RUN_RESULT")
            sha = run["head_sha"]
            if title == "Svitlo Volyn" and not cancelled:
                if boundary is not None:
                    check(timestamp(run["updated_at"]) <= boundary[0], "ORDER_UNCERTAIN")
                    continue
                evidence(run["conclusion"] == "success" and run["run_attempt"] == 1, "LEGACY_RESULT")
                sync.git("merge-base", "--is-ancestor", sha, env["GITHUB_SHA"])
                evidence(sync.oid("log", "-1", "--format=%H", sha, "--", WORKFLOW)
                         == LEGACY_WORKFLOW_REVISION, "REVISION")
                boundary = (timestamp(run["created_at"]), timestamp(run["updated_at"]))
                break
            if sha not in ancestors:
                sync.git("merge-base", "--is-ancestor", sha, "HEAD")
                ancestors.add(sha)
            start, end, result = publication(api, run, trace)
            if result == "empty_cancel":
                cancellations.append((start, end, sha))
                continue
            evidence(trace["found_current"], "COMPLETED_BEFORE_CURRENT")
            occupied.append((start, end, sha))
            if "JOB_STARTED_AT" in env:
                evidence(end.timestamp() <= int(env["JOB_STARTED_AT"]), "JOB_OVERLAP")
            if result in ("skip", "restored"):
                if result == "restored" and run["conclusion"] == "success" and run["run_attempt"] == 1:
                    restored = start
                continue
            if boundary:
                check(end <= boundary[0] and result == "saved", "ORDER_UNCERTAIN")
                continue
            boundary = (start, end)
            if result == "backup":
                pending = run
        if boundary or len(seen) == total:
            break
    else:
        raise SyncError("PAGE_LIMIT")
    evidence(trace["found_current"], "CURRENT")
    evidence(boundary is not None, "NO_BOUNDARY")
    for created, cancelled_at, sha in cancellations:
        evidence(any(start < created <= cancelled_at < end and owner == sha
                     for start, end, owner in occupied), "CANCEL_UNPROVEN")
        check(sync.oid("rev-parse", sha + ":" + WORKFLOW) ==
              sync.oid("rev-parse", "HEAD:" + WORKFLOW), "QUEUE_REVISION")
    trace["cancelled_before_start"] = len(cancellations)
    if len(pages) > 1:
        def identity(page):
            return [(r["id"], r["run_number"], r["head_sha"], r["run_attempt"], r["status"],
                     r["conclusion"], r["display_title"], r["created_at"],
                     r["updated_at"] if r["status"] == "completed" else None)
                    for r in page["workflow_runs"]]
        for i, prior in enumerate(pages, 1):
            evidence(identity(api.get(prefix + str(i))) == identity(prior), "PAGE_CHANGED")
    if pending:
        observe_run(trace, pending)
        changes = read_backup(sync, api, pending, trace, repo_id)
        if restored is not None and restored >= boundary[1]:
            check(not sync.plan("HEAD", changes), "RESTORE_UNCONFIRMED")
            return None
        return changes
    return None


def recover(sync, api, env):
    production_context(env)
    trace = _trace.get()
    token = None
    if trace is None:
        trace = {}
        token = _trace.set(trace)
    trace.update(read_until=monotonic() + READ_SECONDS, gets=0)
    try:
        for attempt in range(2):
            trace.update(found_current=False, jobs=0, waiting=0, retries=attempt)
            try:
                changes = snapshot(sync, api, env, trace)
                break
            except (Incomplete, requests.Timeout, requests.ConnectionError, ReadTimeoutError,
                    ProtocolError, requests.exceptions.ChunkedEncodingError,
                    requests.exceptions.JSONDecodeError, KeyError, TypeError, IndexError, AttributeError) as error:
                delay = max(1, trace.get("retry_after") or 0)
                if attempt or delay > 5 or monotonic() + delay + 1 >= trace["read_until"]:
                    raise
                trace["retry_code"] = failure_code(error, trace)
                sleep(delay)
        check(monotonic() < trace["read_until"], "READ_BUDGET")
    finally:
        trace.pop("read_until", None)
        if token is not None:
            _trace.reset(token)
    # No retry of a state write or of a delivery by the read loop.
    if changes is None:
        return False
    sync.run(changes)
    return True


def main(command, env):
    start = monotonic()
    trace = {key: number(env.get("GITHUB_" + key.upper()))
             for key in ("run_id", "run_number", "run_attempt")}
    trace.update(found_current=False, jobs=0, decision="block")
    token = _trace.set(trace)
    try:
        trace["decision"] = execute(command, env)
    except Exception as error:
        trace["code"] = failure_code(error, trace)
        raise
    finally:
        _trace.reset(token)
        code = trace.get("code", "")
        if (not code or code in ("CURRENT", "PAGE_LIMIT") or
                (trace.get("stage") == "RUNS" and code.startswith("HTTP"))):
            for field in ("other_id", "other_number", "status", "age_s"):
                trace.pop(field, None)
        trace["duration_ms"] = int((monotonic() - start) * 1000)
        try:
            print("[history]", json.dumps(trace, separators=(",", ":")), file=sys.stderr)
        except OSError:
            pass


def execute(command, env):
    production_context(env)
    with TemporaryDirectory() as temp:
        sync = Sync(Path.cwd(), Path(temp) / "index", monotonic() + 90)
        if command == "prepare":
            changed = prepare(sync, Path(env["RUNNER_TEMP"]) / "history-backup", env)
            output = f"changed={str(changed).lower()}"
        else:
            check(command == "recover", "COMMAND")
            with requests.Session() as client:
                restored = recover(sync, Actions(env, client), env)
            if restored:
                print("Історію відновлено. Публікації у цьому запуску пропущено.")
            output = "production=true\nready=" + str(not restored).lower()
        if _trace.get() is not None:
            _trace.get()["stage"] = "OUTPUT"
        with open(env["GITHUB_OUTPUT"], "a", encoding="utf8") as stream:
            print(output, file=stream)
    if command == "prepare":
        return "backup" if changed else "unchanged"
    return "restored_skip" if restored else "ready"


if __name__ == "__main__":
    try:
        main(sys.argv[1], os.environ)
    except SyncError as error:
        raise SystemExit(str(error)) from None
    except Exception as error:
        # Signed URLs, authorization headers and API bodies must stay private.
        raise SystemExit(f"Помилка резервування історії ({type(error).__name__})") from None

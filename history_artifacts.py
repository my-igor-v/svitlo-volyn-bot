"""Preflight recovery and preparation of state-only GitHub Actions backups."""
from contextvars import ContextVar
from copy import deepcopy
from datetime import datetime, timezone
import json
from hashlib import sha256
from io import BytesIO
import os
from pathlib import Path
import re
import sys
from tempfile import TemporaryDirectory
from time import monotonic
from zipfile import BadZipFile, ZipFile

import requests

from state_storage import StateError, DELIVERY_METHODS, PLATFORM_EVENTS, PLATFORM_ISSUES, decode, encode, validate_update
from state_sync import BRANCH, FILES, MODES, WORKFLOW, Sync, SyncError, production_context, same

# Last change to schedule.yml on main before history-v1. Subsequent state-only
# commits keep this revision. A later rollback of the YAML must not qualify.
LEGACY_WORKFLOW_REVISION = "59aa573c3e731a7c552a2019fb8d1f4d556439aa"
NAME = "publication-history-v1"
LIMIT = 4 * 1024 * 1024
TITLES = {f"history-v1 {BRANCH} {mode}": mode for mode in MODES}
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


def request(operation, url, **kwargs):
    trace = _trace.get()
    start = monotonic()
    if trace is not None:
        trace.update(api=operation, http=None, request_id=None, remaining=None, retry_after=None)
    try:
        response = requests.get(url, **kwargs)
        if trace is not None:
            headers = response.headers
            rid = headers.get("X-GitHub-Request-Id")
            if isinstance(rid, str) and re.fullmatch(r"[0-9A-Fa-f]{1,16}(:[0-9A-Fa-f]{1,16}){4}", rid):
                trace["request_id"] = rid
            trace.update(http=number(response.status_code),
                         remaining=number(headers.get("X-RateLimit-Remaining")),
                         retry_after=number(headers.get("Retry-After")))
        return response
    finally:
        if trace is not None:
            trace["api_ms"] = int((monotonic() - start) * 1000)


def failure_code(error, trace):
    if isinstance(error, (SyncError, StateError)):
        code = str(error).partition(" ")[0]
        return code if re.fullmatch("[A-Z_]{2,40}", code) else "UNEXPECTED"
    if isinstance(error, requests.Timeout):
        return "HTTP_TIMEOUT"
    if isinstance(error, requests.exceptions.JSONDecodeError):
        return "HTTP_JSON"
    if isinstance(error, requests.RequestException):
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
    def __init__(self, env):
        self.url = "https://api.github.com/repos/" + production_context(env) + "/actions/"
        self.headers = {"Authorization": "Bearer " + env["GH_TOKEN"], "Accept": "application/vnd.github+json"}

    def get(self, path):
        operation = "runs" if path.startswith("workflows/") else "jobs" if path.endswith("/jobs") else "artifacts"
        response = request(operation, self.url + path, headers=self.headers, timeout=10, allow_redirects=False)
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


def recover(sync, api, env):
    production_context(env)
    repo_id = int(env["GITHUB_REPOSITORY_ID"])
    # Only the latest production run that reached delivery can have unresolved
    # changes: all later deliveries themselves require a successful preflight.
    trace = _trace.get() or {}
    seen = set()
    found_current = False
    for page in range(1, 6):
        trace.update(page=page, stage="RUNS")
        runs = api.get("workflows/schedule.yml/runs?branch=main&event=workflow_dispatch"
                       f"&per_page=100&page={page}")["workflow_runs"]
        for run in runs:
            trace["stage"] = "RUNS"
            observe_run(trace, run)
            if isinstance(run, dict) and type(run.get("id")) is int:
                if run["id"] in seen:
                    trace["duplicate_run"] = True
                seen.add(run["id"])
            if run["id"] == int(env["GITHUB_RUN_ID"]):
                check(TITLES.get(run["display_title"]) == env["RUN_MODE"], "MODE")
                found_current = True
                trace["found_current"] = True
                continue
            if run["display_title"] == "Svitlo Volyn":
                # Stop only at a verified, completed pre-migration dispatch.
                sha = run["head_sha"]
                check(found_current, "LEGACY_ORDER")
                check(run["status"] == "completed", "LEGACY_STATUS")
                check(run["conclusion"] == "success", "LEGACY_RESULT")
                check(run["head_branch"] == "main", "LEGACY_BRANCH")
                check(run["event"] == "workflow_dispatch", "LEGACY_EVENT")
                check(run["path"].split("@")[0] == WORKFLOW, "LEGACY_PATH")
                check(run["repository"]["id"] == run["head_repository"]["id"] == repo_id, "LEGACY_REPO")
                check(re.fullmatch("[0-9a-f]{40}", sha), "LEGACY_SHA")
                sync.git("merge-base", "--is-ancestor", sha, env["GITHUB_SHA"])
                check(sync.oid("log", "-1", "--format=%H", sha, "--", WORKFLOW)
                      == LEGACY_WORKFLOW_REVISION, "REVISION")
                return False
            if run["display_title"] not in TITLES:
                continue
            check(run["head_branch"] == "main", "RUN_BRANCH")
            check(run["event"] == "workflow_dispatch", "RUN_EVENT")
            check(run["path"].split("@")[0] == WORKFLOW, "RUN_PATH")
            check(run["repository"]["id"] == run["head_repository"]["id"] == repo_id, "RUN_REPO")
            if run["status"] in ("queued", "pending", "waiting", "requested"):
                continue
            check(found_current, "COMPLETED_BEFORE_CURRENT" if run["status"] == "completed" else "BEFORE_CURRENT")
            check(run["status"] == "completed", "IN_PROGRESS" if run["status"] == "in_progress" else "STATUS")
            if run["conclusion"] == "success" and run["run_attempt"] == 1:
                return False
            prefix = f"runs/{int(run['id'])}"
            trace["stage"] = "JOBS"
            response = api.get(prefix + "/attempts/1/jobs")
            jobs = response["jobs"]
            if isinstance(jobs, list):
                trace["jobs"] = trace.get("jobs", 0) + len(jobs)
                if isinstance(response, dict) and response.get("total_count", len(jobs)) != len(jobs):
                    trace["jobs_count_mismatch"] = True
            production = [job for job in jobs if job["name"] == "publish"]
            if not production and run["conclusion"] == "cancelled" and not jobs:
                continue
            check(len(production) == 1, "JOBS_MULTIPLE" if production else "JOBS_MISSING")
            if isinstance(production[0], dict) and production[0].get("steps") == []:
                trace["empty_steps"] = True
            steps = {s["name"]: s["conclusion"] for s in production[0]["steps"]}
            if steps.get("Save publication history") == "success":
                return False
            if not any(name.startswith("Check electricity schedules |") and status != "skipped"
                       for name, status in steps.items()):
                continue
            check(steps.get("Check publication history") == "success", "CHECK_FAILED")
            check(steps.get("Prepare publication backup") == "success", "PREPARE_FAILED")
            check(steps.get("Upload publication backup") == "success", "UPLOAD_FAILED")
            trace["stage"] = "ARTIFACTS"
            candidates = [a for a in api.get(prefix + "/artifacts")["artifacts"] if a["name"] == NAME]
            check(len(candidates) == 1, "BACKUP_MULTIPLE" if candidates else "BACKUP_MISSING")
            artifact = candidates[0]
            check(not artifact["expired"], "BACKUP_EXPIRED")
            check(artifact["size_in_bytes"] <= LIMIT, "BACKUP_SIZE")
            check(artifact["workflow_run"]["id"] == run["id"], "BACKUP_RUN")
            check(artifact["workflow_run"]["head_branch"] == "main", "BACKUP_BRANCH")
            trace["stage"] = "ARCHIVE"
            changes = verify(sync, api.download(artifact["id"]), artifact, run, repo_id)
            sync.run(changes)
            return True
        if len(runs) < 100:
            check(found_current, "CURRENT")
            return False
    raise SyncError("PAGE_LIMIT Неможливо підтвердити попередню історію")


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
            restored = recover(sync, Actions(env), env)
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

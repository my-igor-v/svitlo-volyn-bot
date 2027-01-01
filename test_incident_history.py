"""Offline reconstruction. All IDs, responses and delivery evidence are synthetic."""
from contextlib import redirect_stderr
from datetime import datetime, timedelta, timezone
from io import StringIO
import json
import unittest
from unittest.mock import Mock, mock_open, patch

import history_artifacts as h
from test_history_artifacts import api_for, archive, artifacts, context, current_run, jobs_for, metadata, page, run_info


def run(n, status="completed", result="failure"):
    stamp = (datetime(2026, 11, 1, tzinfo=timezone.utc) + timedelta(minutes=n)).isoformat()
    return dict(run_info(), id=n, run_number=n, status=status,
                conclusion=result if status == "completed" else None,
                created_at=stamp, updated_at=stamp)


def jobs(delivered=False):
    return jobs_for(run_info(), "backup" if delivered else "skip")


def waiting(n, title="Svitlo Volyn", status="queued"):
    return dict(run(n, status), display_title=title)


EMPTY = {"jobs": [], "total_count": 0}


class Incident(unittest.TestCase):
    def setUp(self):
        self.sleep = self.enterContext(patch.object(h, "sleep"))

    def replay(self, responses, code=None, current=123, retry=False):
        sha = next((r["head_sha"] for r in responses[0]["workflow_runs"] if r["id"] == current), "a"*40)
        env = dict(context(), GH_TOKEN="secret-marker", GITHUB_OUTPUT="mock", GITHUB_SHA=sha,
                   GITHUB_RUN_ID=str(current), GITHUB_RUN_NUMBER=str(current))
        log = StringIO()
        output = mock_open()
        if retry:
            responses = responses * 2
        with (patch.object(h, "TemporaryDirectory") as temp, patch.object(h, "Sync") as sync,
              patch.object(h.Actions, "get", side_effect=responses) as get,
              patch.object(h.Actions, "download", return_value=b"invalid") as download,
              patch("builtins.open", output), redirect_stderr(log)):
            temp.return_value.__enter__.return_value = "."
            if code:
                with self.assertRaises((h.SyncError, KeyError, h.BadZipFile)):
                    h.main("recover", env)
                output.assert_not_called()
            else:
                h.main("recover", env)
                self.assertIn("ready=true", output().write.call_args_list[0].args[0])
            sync.return_value.run.assert_not_called()
            self.assertEqual(get.call_count, len(responses))
            self.assertEqual(download.call_count, int(code == "ZIP_INVALID"))
        self.assertEqual(len(log.getvalue().splitlines()), 1)
        self.assertNotIn("secret-marker", log.getvalue())
        data = json.loads(log.getvalue().removeprefix("[history] "))
        self.assertEqual(data.get("code"), code)
        self.assertEqual(data["decision"], "block" if code else "ready")
        return data

    def test_actual_15223_to_15227(self):
        # Historical titles and times. Empty Jobs + matching detail are explicit
        # additional assumptions: the old implementation never fetched them.
        ok = run(15223, result="success")
        ok.update(created_at="2026-12-29T09:52:18Z", updated_at="2026-12-29T09:53:03Z")
        delayed = dict(waiting(15224), created_at="2026-12-29T09:54:18Z",
                       updated_at="2026-12-29T09:54:18Z", head_sha="b"*40)
        a, b = run(15225), run(15226)
        a.update(created_at="2026-12-29T09:56:18Z", updated_at="2026-12-29T09:56:35Z")
        b.update(created_at="2026-12-29T09:58:17Z", updated_at="2026-12-29T09:58:52Z")
        me = lambda n: run(n, "in_progress")
        saved = jobs_for(ok, "saved")
        self.replay([page(me(15225), delayed, ok), EMPTY, delayed, saved], current=15225)
        self.replay([page(me(15226), a, delayed, ok), jobs_for(a, "skip"), EMPTY, delayed, saved],
                    current=15226)
        late = dict(me(15224), head_sha="b"*40)
        self.replay([page(b, a, late, ok)], "COMPLETED_BEFORE_CURRENT", 15224, True)
        done = dict(delayed, display_title=ok["display_title"], status="completed",
                    conclusion="failure", updated_at="2026-12-29T10:01:06Z")
        skipped = jobs_for(done, "skip")
        skipped["jobs"][0]["started_at"] = "2026-12-29T10:00:55Z"
        self.replay([page(me(15227), b, a, done, ok), jobs_for(b, "skip"),
                     jobs_for(a, "skip"), skipped, saved], current=15227)
        # With the new algorithm 15225 could have delivered and saved.
        a["conclusion"] = "success"
        self.replay([page(me(15226), a, delayed, ok), jobs_for(a, "saved"), EMPTY, delayed],
                    current=15226)

    def test_reconstructed_execution_order(self):
        ok = run(15180, result="success")
        first = run(15179, result="success")
        self.replay([page(run(15180, "in_progress"), first), jobs_for(first, "saved")], current=15180)
        delayed = run(15181, "in_progress")
        failures = []
        for n in range(15182, 15193):
            responses = [page(run(n, "in_progress"), *failures, delayed, ok)]
            responses += [jobs_for(x, "skip") for x in failures]
            data = self.replay(responses, "IN_PROGRESS", n, True)
            self.assertEqual((data["other_number"], data["jobs"]), (15181, 3 * (n - 15182)))
            self.assertTrue(data["found_current"])
            failures.insert(0, run(n))
        data = self.replay([page(*failures, delayed, ok)], "COMPLETED_BEFORE_CURRENT", 15181, True)
        self.assertEqual(data["other_id"], 15192)
        failures.append(run(15181))
        data = self.replay([page(run(15193, "in_progress"), *failures, ok)]
                           + [jobs_for(x, "skip") for x in failures] + [jobs_for(ok, "saved")], current=15193)
        self.assertEqual(data["jobs"], 39)

    def test_status_and_order(self):
        me, ok = current_run(), run(121, result="success")
        for status in h.WAITING:
            q = waiting(122, status=status)
            self.replay([page(me, q, ok), EMPTY, q, jobs_for(ok, "saved")])
        self.replay([page(me, run(122, "secret-marker"))], "STATUS", retry=True)
        self.replay([page(run(124, "in_progress"), me)], "BEFORE_CURRENT", retry=True)
        self.replay([page(run(124, result="success"), me)], "COMPLETED_BEFORE_CURRENT", retry=True)
        self.replay([page()], "CURRENT", retry=True)
        self.replay([page(me)], "NO_BOUNDARY", retry=True)

    def test_queue_requires_consistent_origin_and_attempt(self):
        q, p, ok = waiting(122), waiting(121), run(120, result="success")
        listing = page(current_run(), q, p, ok)
        self.replay([listing, EMPTY, q, EMPTY, p, jobs_for(ok, "saved")])
        self.replay([listing, jobs_for(q, "saved")], "QUEUE_JOBS", retry=True)
        self.replay([listing, EMPTY, dict(q, status="in_progress")], "QUEUE_CHANGED", retry=True)
        self.replay([page(current_run(), dict(q, run_attempt=2))], "QUEUE_ATTEMPT", retry=True)
        self.replay([page(current_run(), dict(q, workflow_id=333))], "RUN_PATH")
        self.replay([page(current_run(), dict(q, display_title="secret-marker"))], "RUN_TITLE", retry=True)
        changed = dict(q, display_title=ok["display_title"])
        self.replay([listing, EMPTY, changed, page(current_run(), changed, p, ok), EMPTY, changed,
                     EMPTY, p, jobs_for(ok, "saved")])

    def test_pagination(self):
        test = dict(run_info(), display_title="history-v1 refs/heads/main check")
        first = dict(total_count=101, workflow_runs=[current_run()] + [
            dict(test, id=i, run_number=i) for i in range(122, 23, -1)])
        ok = run(23, result="success")
        second = dict(total_count=101, workflow_runs=[ok])
        self.replay([first, dict(second, workflow_runs=[current_run()])], "DUPLICATE_RUN", retry=True)
        self.replay([first, dict(second, total_count=102)], "PAGE_COUNT", retry=True)
        self.replay([first, second, jobs_for(ok, "saved"), second], "PAGE_CHANGED", retry=True)
        self.replay([first, second, jobs_for(ok, "saved"), first, second])
        refreshed = dict(first, workflow_runs=[dict(r, url="new") for r in first["workflow_runs"]])
        self.replay([first, second, jobs_for(ok, "saved"), refreshed, second])
        self.replay([page(current_run(), run(121))], "PAGE_GAP", retry=True)

    def test_incident_6_long_chain(self):
        ok = run(17370, result="success")
        slow = dict(run(17371), updated_at=run(17374)["updated_at"])
        cancelled = run(17372, result="cancelled")
        failures = [run(n) for n in range(17445, 17372, -1)]
        listing = page(run(17446, "in_progress"), *failures, cancelled, slow, ok)
        replies = [listing, *(jobs_for(r, "skip") for r in failures), EMPTY,
                   jobs_for(slow, "skip"), jobs_for(ok, "saved")]
        self.assertLess(len(replies), h.MAX_GETS)
        data = self.replay(replies, current=17446)
        self.assertEqual(data["cancelled_before_start"], 1)

    def test_empty_cancel_needs_exclusive_owner(self):
        saved = run(121, result="success")
        cancelled = run(122, result="cancelled")
        for owner, item in [(saved, cancelled),
                            (dict(saved, updated_at=cancelled["updated_at"]), cancelled),
                            (dict(saved, updated_at=run(123)["updated_at"]), dict(cancelled, head_sha="b"*40))]:
            self.replay([page(current_run(), item, owner), EMPTY, jobs_for(owner, "saved")],
                        "CANCEL_UNPROVEN", retry=True)
        self.replay([page(current_run(), dict(cancelled, run_attempt=2)), EMPTY], "JOBS_MISSING", retry=True)
        partial = jobs_for(cancelled, "backup")
        partial["jobs"][0]["steps"][1]["conclusion"] = "cancelled"
        self.replay([page(current_run(), cancelled), partial], "DELIVERY_UNCERTAIN")

    def test_pending_metadata_and_optional_jobs(self):
        q, saved = waiting(124), run(122, result="success")
        detail = dict(q, updated_at=run(125)["updated_at"], status="pending")
        job = jobs_for(saved, "saved")["jobs"][0]
        job["steps"] = [s for s in job["steps"] if s["name"] not in (h.PREPARE, h.UPLOAD)]
        self.replay([page(q, current_run(), saved), EMPTY, detail, dict(total_count=1, jobs=[job])])
        pending = jobs_for(q, "skip")
        pending["jobs"][0].update(status="queued", conclusion=None, steps=[])
        self.replay([page(q, current_run(), saved), pending, detail, dict(total_count=1, jobs=[job])])

    def test_cancel_during_current_checkout(self):
        clock = self.enterContext(patch.object(h, "datetime", wraps=datetime))
        clock.now.return_value = datetime(2026, 11, 2, tzinfo=timezone.utc)
        ok = run(122, result="success")
        me = run(123, "in_progress")
        item = dict(run(124, result="cancelled"), display_title="Svitlo Volyn")
        env = dict(context(), JOB_STARTED_AT=str(int(h.timestamp(me["created_at"]).timestamp())))
        api, sync = Mock(), Mock()
        replies = [page(item, me, ok), EMPTY, jobs_for(ok, "saved")]
        api.get.side_effect = replies
        self.assertFalse(h.recover(sync, api, env))
        sync.oid.side_effect = ["a"*40, "b"*40]
        api.get.side_effect = replies
        with self.assertRaisesRegex(h.SyncError, "QUEUE_REVISION"):
            h.recover(sync, api, env)
        sync.run.assert_not_called()

    def test_job_evidence(self):
        ok = run(121, result="success")
        runs = page(current_run(), run_info(), ok)
        empty = jobs()
        empty["jobs"][0]["steps"] = []
        for response, code in [({}, "JOBS_FORMAT"), (EMPTY, "JOBS_MISSING"),
                               (empty, "STEPS_EMPTY"), (dict(jobs(), total_count=2), "JOBS_COUNT"),
                               ({"jobs": jobs()["jobs"] * 2, "total_count": 6}, "JOBS_MULTIPLE")]:
            self.replay([runs, response], code, retry=True)
        self.replay([runs, jobs(), jobs_for(ok, "saved")])
        self.replay([runs, EMPTY, runs, jobs(), jobs_for(ok, "saved")])
        self.replay([page(current_run(), dict(run_info(), run_attempt=2, conclusion="success"), ok),
                     jobs(), jobs_for(ok, "saved")])

    def test_delivery_without_save(self):
        runs = page(current_run(), run_info())
        response = jobs(True)
        response["jobs"][0]["steps"].pop()
        self.replay([runs, response], "STEPS_INCOMPLETE", retry=True)
        for step, code in [(h.UPLOAD, "UPLOAD_FAILED"), (h.PREPARE, "PREPARE_FAILED"),
                           (h.GROUPS[0], "DELIVERY_UNCERTAIN")]:
            response = jobs(True)
            next(s for s in response["jobs"][0]["steps"] if s["name"] == step)["conclusion"] = "failure"
            self.replay([runs, response], code)
        for count, code in enumerate(("BACKUP_MISSING", "ZIP_INVALID", "BACKUP_MULTIPLE")):
            self.replay([runs, jobs(True), artifacts(*[metadata(b"invalid")] * count)], code, retry=count != 1)

    def test_retry_restarts_from_first_page(self):
        def response(data, status=200):
            value = Mock(status_code=status, headers={"Retry-After": "2"} if status != 200 else {})
            value.json.return_value = data
            return value

        env = dict(context(), GH_TOKEN="secret-marker")
        ok = run(122, result="success")
        first = response(page(current_run(), ok))
        for failure in (429, 500, 502, 503, 504, h.requests.Timeout(), h.requests.ConnectionError()):
            bad = response({}, failure) if isinstance(failure, int) else failure
            self.sleep.reset_mock()
            with patch.object(h.requests, "get", side_effect=[
                    first, bad, first, response(jobs_for(ok, "saved"))]) as get:
                self.assertFalse(h.recover(Mock(), h.Actions(env), env))
                self.assertEqual(get.call_count, 4)
                self.assertEqual(get.call_args_list[:2], get.call_args_list[2:])
                self.sleep.assert_called_once_with(2 if isinstance(failure, int) else 1)
        # An earlier success must not be reused if the new page is ambiguous.
        with patch.object(h.requests, "get", side_effect=[
                first, response({}, 503), response(page(current_run(), run(122, "in_progress")))]) as get:
            with self.assertRaisesRegex(h.SyncError, "IN_PROGRESS"):
                h.recover(Mock(), h.Actions(env), env)
            self.assertEqual(get.call_count, 3)

    def test_get_and_time_budget(self):
        env = dict(context(), GH_TOKEN="secret-marker")
        with patch.object(h, "MAX_GETS", 1), patch.object(h.requests, "get") as get:
            get.return_value.headers = {}
            get.return_value.status_code = 200
            get.return_value.json.return_value = page(current_run(), run_info())
            with self.assertRaisesRegex(h.SyncError, "READ_BUDGET"):
                h.recover(Mock(), h.Actions(env), env)
            get.assert_called_once()
        with patch.object(h, "monotonic", side_effect=[0, h.READ_SECONDS]), patch.object(h.requests, "get") as get:
            with self.assertRaisesRegex(h.SyncError, "READ_BUDGET"):
                h.recover(Mock(), h.Actions(env), env)
            get.assert_not_called()

    def test_forced_and_unordered_delivery(self):
        forced = dict(run_info(), display_title="history-v1 refs/heads/main both")
        older = dict(run(121), updated_at="2026-12-29T08:25:00Z")
        saved = jobs_for(forced, "saved")
        self.replay([page(current_run(), forced), saved])
        self.replay([page(current_run(), forced, older), saved, jobs_for(older, "backup")],
                    "ORDER_UNCERTAIN")
        self.replay([page(current_run(), forced), dict(saved, jobs=saved["jobs"][:1], total_count=1)])
        saved["jobs"][0]["run_attempt"] = 2
        self.replay([page(current_run(), forced), saved], "JOB_ORIGIN")

    def test_job_overlap_and_different_workflow_revision(self):
        api, sync = Mock(), Mock()
        env = dict(context(), JOB_STARTED_AT="1")
        ok = run(122, result="success")
        api.get.side_effect = [page(current_run(), ok), jobs_for(ok, "saved")] * 2
        with self.assertRaisesRegex(h.SyncError, "JOB_OVERLAP"):
            h.recover(sync, api, env)
        api.get.side_effect = [page(current_run(), waiting(122), run(121))]
        sync.oid.side_effect = ["a"*40, "b"*40]
        with self.assertRaisesRegex(h.SyncError, "QUEUE_REVISION"):
            h.recover(sync, api, context())
        sync.run.assert_not_called()

    def test_workflow_recovery_is_not_a_saved_boundary(self):
        recovered = run(122, result="success")
        self.replay([page(current_run(), recovered), jobs_for(recovered, "restored")],
                    "NO_BOUNDARY", retry=True)
        prior = run(121)
        self.replay([page(current_run(), recovered, prior), jobs_for(recovered, "restored"),
                     jobs_for(prior, "backup"), artifacts()], "BACKUP_MISSING", retry=True)

    def test_updated_and_unchanged_schedule_after_gate(self):
        from test_platform_resilience import DAY, ENV, ResilienceTests
        fixture = ResilienceTests()
        states = {group: {DAY: [0]*48, "_viber": {DAY: [0]*48}} for group in ("3.1", "5.1")}
        ok = run(122, result="success")
        for expected in (["tg", "vb"], []):
            self.replay([page(current_run(), ok), jobs_for(ok, "saved")])
            for group, state in states.items():
                self.assertEqual(fixture.cycle(group, state, ENV, event="photo"), (0, expected))
                self.assertEqual(state[DAY][21], 1)
                self.assertEqual(state["_viber"][DAY][21], 1)
                if group == "3.1" and expected:
                    self.assertEqual(states["5.1"][DAY][21], 0)

    def test_http_allowlist_and_call_count(self):
        env = dict(context(), GH_TOKEN="secret-marker", GITHUB_RUN_NUMBER="secret-marker")
        for status in (403, 429, 500, 502, 503, 504, None):
            log = StringIO()
            with (patch.object(h, "TemporaryDirectory") as temp, patch.object(h, "Sync"),
                  patch.object(h.requests.Session, "get") as get, redirect_stderr(log)):
                temp.return_value.__enter__.return_value = "."
                get.return_value.status_code = status
                get.return_value.headers = {"Location": "https://secret-marker",
                                            "X-GitHub-Request-Id": "AB:CD:01:02:03",
                                            "X-RateLimit-Remaining": "0", "Retry-After": "15"}
                if status is None:
                    get.side_effect = h.requests.Timeout("secret-marker")
                with self.assertRaises(h.SyncError if status else h.requests.Timeout):
                    h.main("recover", env)
                self.assertEqual(get.call_count, 1 if status else 2)
            self.assertNotIn("secret-marker", log.getvalue())
            data = json.loads(log.getvalue().removeprefix("[history] "))
            self.assertEqual((data["api"], data["http"]), ("runs", status))
            self.assertEqual(data["code"], "HTTP_GET" if status else "HTTP_TIMEOUT")
            if status:
                self.assertEqual((data["remaining"], data["retry_after"], data["request_id"]),
                                 (0, 15, "AB:CD:01:02:03"))

    def test_valid_backup_and_hash_failures(self):
        before = {"_emergency": False}
        after = {"_emergency": True}
        edits = h.encode(h.delta(before, after))
        name = h.FILES[0]
        hashes = dict(base=h.digest(h.encode(before)), edits=h.digest(edits))
        for field in (None, "base", "edits"):
            values = dict(hashes)
            if field:
                values[field] = "invalid"
            manifest = dict(schema=1, repository=77, run=122, attempt=1, branch=h.BRANCH,
                            mode="normal", head="a"*40, base="b"*40, files={name: values})
            raw = archive({"manifest.json": h.encode(manifest), name: edits})
            api = api_for(raw)
            sync = Mock()
            sync.git.return_value = h.encode(before)
            if field:
                with self.assertRaisesRegex(h.SyncError, "^HASH_" + field.upper()):
                    h.recover(sync, api, context())
                sync.run.assert_not_called()
            else:
                self.assertTrue(h.recover(sync, api, context()))
                sync.run.assert_called_once_with({name: (before, after)})
            self.assertEqual(api.get.call_count, 3)
            api.download.assert_called_once_with(45)

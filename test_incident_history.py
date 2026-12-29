"""Offline reconstruction. All IDs, responses and delivery evidence are synthetic."""
from contextlib import redirect_stderr
from io import StringIO
import json
import unittest
from unittest.mock import Mock, mock_open, patch

import history_artifacts as h
from test_history_artifacts import api_for, archive, context, current_run, metadata, run_info


def run(n, status="completed", result="failure"):
    return dict(run_info(), id=n, run_number=n, status=status, conclusion=result,
                created_at="2026-12-29T08:26:19Z")


def jobs(delivered=False):
    steps = {"Check publication history": "success" if delivered else "failure",
             "Check electricity schedules | 3.1": "success" if delivered else "skipped",
             "Save publication history": "skipped"}
    if delivered:
        steps.update({"Prepare publication backup": "success", "Upload publication backup": "success"})
    return {"jobs": [{"name": "publish", "steps": [
        {"name": name, "conclusion": value} for name, value in steps.items()]}]}


def page(*runs):
    return {"workflow_runs": list(runs)}


class Incident(unittest.TestCase):
    def replay(self, responses, code=None, current=123):
        env = dict(context(), GH_TOKEN="secret-marker", GITHUB_OUTPUT="mock",
                   GITHUB_RUN_ID=str(current), GITHUB_RUN_NUMBER=str(current))
        log = StringIO()
        output = mock_open()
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

    def test_reconstructed_execution_order(self):
        ok = run(15180, result="success")
        self.replay([page(run(15180, "in_progress"), run(15179, result="success"))], current=15180)
        delayed = run(15181, "in_progress", None)
        failures = []
        for n in range(15182, 15193):
            responses = [page(run(n, "in_progress"), *failures, delayed, ok)] + [jobs()] * len(failures)
            data = self.replay(responses, "IN_PROGRESS", n)
            self.assertEqual((data["other_number"], data["jobs"]), (15181, n - 15182))
            self.assertTrue(data["found_current"])
            self.assertIn("age_s", data)
            failures.insert(0, run(n))
        data = self.replay([page(*failures, delayed, ok)], "COMPLETED_BEFORE_CURRENT", 15181)
        self.assertEqual(data["other_id"], 15192)
        self.assertFalse(data["found_current"])
        data = self.replay([page(run(15193, "in_progress"), *failures, run(15181), ok)]
                           + [jobs()] * 12, current=15193)
        self.assertEqual(data["jobs"], 12)

    def test_status_and_order(self):
        me, ok = current_run(), run(121, result="success")
        for status in ("queued", "pending", "waiting", "requested"):
            self.replay([page(me, run(122, status), ok)])
        self.replay([page(me, run(122, "secret-marker"))], "STATUS")
        self.replay([page(run(124, "in_progress"), me)], "BEFORE_CURRENT")
        self.replay([page(ok, me)], "COMPLETED_BEFORE_CURRENT")
        self.replay([page()], "CURRENT")
        self.replay([page(me, ok)])

    def test_pagination(self):
        queued = [run(i, "queued") for i in range(100)]
        self.assertEqual(self.replay([page(*queued), page(*queued[:2])], "CURRENT")["page"], 2)
        self.replay([page(*queued)] * 5, "PAGE_LIMIT")
        # Existing algorithm tolerates a repeated current ID across pages.
        data = self.replay([page(current_run(), *queued[1:]), page(current_run(), run(122, result="success"))])
        self.assertTrue(data["duplicate_run"])

    def test_job_evidence(self):
        runs = page(current_run(), run_info(), run(121, result="success"))
        for response, code in [({}, "JOBS_FORMAT"), ({"jobs": []}, "JOBS_MISSING"),
                               ({"jobs": [{"name": "publish"}]}, "JOBS_FORMAT"),
                               ({"jobs": jobs()["jobs"] * 2}, "JOBS_MULTIPLE")]:
            self.replay([runs, response], code)
        self.replay([runs, jobs()])
        self.assertTrue(self.replay([runs, dict(jobs(), total_count=2)])["jobs_count_mismatch"])
        data = self.replay([runs, {"jobs": [{"name": "publish", "steps": []}]}])
        self.assertTrue(data["empty_steps"])

    def test_delivery_without_save(self):
        runs = page(current_run(), run_info())
        response = jobs(True)
        response["jobs"][0]["steps"].pop()
        self.replay([runs, response], "UPLOAD_FAILED")
        for count, code in enumerate(("BACKUP_MISSING", "ZIP_INVALID", "BACKUP_MULTIPLE")):
            self.replay([runs, jobs(True), {"artifacts": [metadata(b"invalid")] * count}], code)

    def test_http_allowlist_and_call_count(self):
        env = dict(context(), GH_TOKEN="secret-marker", GITHUB_RUN_NUMBER="secret-marker")
        for status in (403, 429, 500, 502, 503, 504, None):
            log = StringIO()
            with (patch.object(h, "TemporaryDirectory") as temp, patch.object(h, "Sync"),
                  patch.object(h.requests, "get") as get, redirect_stderr(log)):
                temp.return_value.__enter__.return_value = "."
                get.return_value.status_code = status
                get.return_value.headers = {"Location": "https://secret-marker",
                                            "X-GitHub-Request-Id": "AB:CD:01:02:03",
                                            "X-RateLimit-Remaining": "0", "Retry-After": "15"}
                if status is None:
                    get.side_effect = h.requests.Timeout("secret-marker")
                with self.assertRaises(h.SyncError if status else h.requests.Timeout):
                    h.main("recover", env)
                get.assert_called_once()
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

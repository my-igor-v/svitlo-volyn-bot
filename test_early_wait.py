"""Offline final pass with real state validation, clock control and fake transports."""
from datetime import datetime, timedelta
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

import requests

import bot
import delivery
import reminder_timing as early
from test_platform_resilience import ENV, FakeAdminIO


class DirectWorker:
    def __init__(self, deadline):
        self.deadline = deadline

    def __call__(self, function, *args, **kwargs):
        return function(*args, **kwargs)


class EarlyTests(unittest.TestCase):
    def setUp(self):
        self.folder = Path(self.enterContext(TemporaryDirectory()))
        self.event = datetime(2026, 12, 25, 13, tzinfo=bot.KYIV)
        self.now = self.event.timestamp() - 930
        self.mono = 100.
        self.env_file = self.folder / "env"
        self.snapshot = self.folder / "lapka"
        self.enterContext(patch.dict(os.environ, dict(
            ENV, GITHUB_REF="refs/heads/main", GITHUB_RUN_ID="123", GITHUB_RUN_ATTEMPT="1",
            REMINDER_EARLY_WAIT_ENABLED="true", RUN_MODE="normal", RUNNER_TEMP=str(self.folder),
            JOB_STARTED_AT=str(int(self.now)-12), GITHUB_ENV=str(self.env_file),
            LAPKA_SNAPSHOT_FILE=str(self.snapshot))))
        self.enterContext(patch("bot.group_state_file", side_effect=lambda g: self.folder / g))
        for module in (early, delivery, bot):
            self.enterContext(patch.object(module, "monotonic", side_effect=lambda: self.mono))
        for module in (early, delivery):
            self.enterContext(patch.object(module, "time", side_effect=lambda: self.now))
        clock = self.enterContext(patch("bot.datetime", wraps=datetime))
        clock.now.side_effect = lambda tz: datetime.fromtimestamp(self.now, tz)
        self.sleep = self.enterContext(patch("reminder_timing.sleep", side_effect=self.advance))
        self.retry = self.enterContext(patch("delivery.sleep", side_effect=self.advance))
        self.enterContext(patch("bot.run_platforms", side_effect=self.workers))
        self.ok = Mock(status_code=200, json=lambda: {"ok": True, "status": 0})
        self.http = self.enterContext(patch("requests.sessions.Session.request", return_value=self.ok))
        self.ends = []
        self.write_snapshot()
        for group in bot.SUPPORTED_GROUPS:
            bot.group_state_file(group).write_text('{"_emergency":false}', encoding="utf-8")

    def workers(self, names, handle):
        for name in names:
            worker = DirectWorker(self.mono + 60)
            handle(name, worker)
            self.ends.append(worker.deadline)

    def write_snapshot(self, emergency=False):
        operator = dict(key=bot.LAPKA_OPERATOR_KEY, type="oblenergo", code="oblenergo",
                        hasEmergency=emergency, queues=[dict(id=g) for g in bot.SUPPORTED_GROUPS])
        data = dict(appSlug="lutsk", areaSlug="volynska-oblast", defaultOperatorKey=bot.LAPKA_OPERATOR_KEY,
                    todayDateIso=early.local(self.now).date().isoformat(), operators=[operator])
        self.snapshot.write_text(json.dumps(dict(schema_version=1, fetched_at=early.local(self.now).isoformat(),
                                                 data=data)), encoding="utf-8")

    def advance(self, seconds):
        self.mono += seconds
        self.now += seconds

    def stage(self, group="3.1", restore=False, deadline=158, age=200, retries=0):
        day = early.local(self.now).date().isoformat()
        slots = [0] * 48
        slots[47 if self.event.hour == 0 else 25 if restore else 26] = 1
        schedules = {day: slots}
        if self.event.hour == 0:
            schedules[self.event.date().isoformat()] = [0] * 48
        records = {d: dict(source="official", updated=early.local(self.now).isoformat(), slots=s)
                   for d, s in schedules.items()}
        state = dict(_official=records, _emergency=False, _viber=dict(_emergency=False))
        bot.group_state_file(group).write_text(json.dumps(state), encoding="utf-8")
        events, policies = {}, {}
        for name in early.PLATFORMS:
            policy = delivery.Policy({}, Mock(), lambda: self.now)
            policy.deadline = deadline
            policy.retries[name.lower()] = retries
            policies[name.lower()] = policy
            events[name] = []
            check = bot.check_restore_reminders if restore else bot.check_reminders
            check(schedules, {}, None, Mock(), early=events[name])
        early.stage(group, events, policies, state, schedules, {d: self.now+age for d in schedules},
                    self.now+300, 190)
        if self.env_file.exists():
            for line in self.env_file.read_text().splitlines():
                key, value = line.split("=")
                os.environ[key] = value

    def change(self, group="3.1", **updates):
        path = bot.group_state_file(group)
        state = bot.load_state(path)
        state.update(updates)
        bot.save_state(state, path)

    def test_both_groups_and_platforms_one_wait(self):
        self.stage()
        self.stage("5.1", restore=True)
        self.sleep.assert_not_called()
        early.main()
        self.sleep.assert_called_once_with(30)
        self.assertEqual(self.http.call_count, 4)
        self.assertEqual(self.ends, [148, 148, 158, 158])
        for call in self.http.call_args_list:
            self.assertEqual(call.kwargs["method"].lower(), "post")
            self.assertIn("15 хв", call.kwargs["json"]["text"])
            self.assertLess(call.kwargs["timeout"], 30)
        for group, field in zip(bot.SUPPORTED_GROUPS, ("_reminders", "_restore_reminders")):
            state = bot.load_state(bot.group_state_file(group))
            for history in (state, state["_viber"]):
                self.assertEqual(history[field]["2026-12-25T13:00"]["status"], "sent")
        early.main()
        self.assertEqual(self.http.call_count, 4)
        self.sleep.assert_called_once()

    def test_main_urgent_schedule_and_emergency_before_wait(self):
        day = self.event.date().isoformat()
        slots = [0]*48
        slots[25] = 1
        official = {day: dict(source="official", slots=slots, updated=early.local(self.now).isoformat())}
        monitor = official, {day: dict(status="verified", age_seconds=1)}, 1
        self.change(_emergency=True, _viber={"_emergency": True})
        with (patch.object(sys, "argv", ["bot.py", "--group", "3.1"]),
              patch("bot.AdminIO", FakeAdminIO), patch("bot.create_schedule_image", return_value=b"mock"),
              patch("official_source.get_official_monitor", return_value=monitor) as check,
              patch("bot.fetch_lapka_region") as fetch):
            bot.main()
            self.sleep.assert_not_called()
            self.assertEqual(self.http.call_count, 4)
            for line in self.env_file.read_text().splitlines():
                key, value = line.split("=")
                os.environ[key] = value
            early.main()
            self.sleep.assert_called_once_with(30)
            self.assertEqual(self.http.call_count, 6)
            check.assert_called_once()
            fetch.assert_not_called()

    def test_disabled_and_other_modes(self):
        for flag, mode in (("", "normal"), ("false", "normal"), ("bad", "normal"),
                           ("true", "check"), ("true", "test-reminder"), ("true", "today")):
            with patch.dict(os.environ, REMINDER_EARLY_WAIT_ENABLED=flag, RUN_MODE=mode):
                self.stage()
                self.assertFalse(self.env_file.exists())
        self.stage()
        del os.environ["REMINDER_EARLY_WAIT_ENABLED"]
        early.main()
        self.sleep.assert_not_called()
        self.http.assert_not_called()

    def test_boundaries_and_scaling(self):
        for count in (2, 4, 6, 12):
            for delay in (60, 30, 0, -65):
                self.sleep.reset_mock()
                entries = [dict(group=i, platform=p, event=self.now+900+delay)
                           for i in range(count) for p in early.PLATFORMS]
                self.assertTrue(early.wait_once(entries, self.mono+100))
                self.assertEqual(self.sleep.call_count, int(delay > 0))
                if delay > 0:
                    self.sleep.assert_called_once_with(delay)

    def test_sixteen_minutes_cannot_extend_platform(self):
        self.advance(-30)
        os.environ["JOB_STARTED_AT"] = str(int(self.now))
        self.write_snapshot()
        self.stage(deadline=self.mono+60)
        early.main()
        self.sleep.assert_not_called()
        self.http.assert_not_called()

    def test_synthetic_group_pipeline(self):
        for count in (2, 4, 6, 12):
            groups = ("3.1", "5.1") + tuple(f"mock{i}" for i in range(count - 2))
            with self.subTest(count=count), patch.object(bot, "SUPPORTED_GROUPS", groups):
                self.sleep.reset_mock()
                self.http.reset_mock()
                self.now = self.event.timestamp()-930
                self.mono = 100.
                self.folder = Path(self.enterContext(TemporaryDirectory()))
                os.environ["RUNNER_TEMP"] = str(self.folder)
                self.env_file = self.folder / "env"
                os.environ["GITHUB_ENV"] = str(self.env_file)
                self.write_snapshot()
                for group in bot.SUPPORTED_GROUPS:
                    self.stage(group)
                early.main()
                self.sleep.assert_called_once_with(30)
                self.assertEqual(self.http.call_count, 2*count)

    def test_late_final_phase(self):
        self.stage()
        self.advance(35)
        early.main()
        self.sleep.assert_not_called()
        self.assertEqual(self.http.call_count, 2)

    def test_expiry_after_oversleep(self):
        self.stage(age=31)
        self.sleep.side_effect = lambda seconds: self.advance(seconds+2)
        early.main()
        self.sleep.assert_called_once()
        self.http.assert_not_called()

    def test_insufficient_budgets(self):
        self.stage(deadline=133)
        early.main()
        os.environ["JOB_STARTED_AT"] = str(int(self.now)-112)
        early.main()
        self.sleep.assert_not_called()
        self.http.assert_not_called()

    def test_peer_cooldown_and_recent_schedule(self):
        self.stage()
        self.change("5.1", _delivery_limits={"telegram": self.now+120})
        slots = [0]*48
        slots[26] = 1
        day = self.event.date().isoformat()
        self.change(_viber={"_emergency": False, day: slots, "_schedule_publications": {
            day: {"sent_at": early.local(self.now).isoformat(), "slots": slots}}})
        early.main()
        self.sleep.assert_not_called()
        self.http.assert_not_called()

    def test_run_attempt_checksum_and_platform_isolation(self):
        self.stage()
        for key in ("GITHUB_RUN_ID", "GITHUB_RUN_ATTEMPT"):
            with patch.dict(os.environ, {key: "999"}):
                early.main()
        self.sleep.assert_not_called()
        early.path_for(early.identity("3.1", "Telegram")).write_bytes(b"{}")
        early.main()
        self.http.assert_called_once()
        self.assertIn("viber", self.http.call_args.kwargs["url"])

    def test_version_changed_while_waiting(self):
        self.stage()
        self.stage("5.1")
        def changed(seconds):
            self.advance(seconds)
            records = bot.load_state(bot.group_state_file("3.1"))["_official"]
            records["2026-12-25"]["updated"] = early.local(self.now).isoformat()
            self.change(_official=records)
        self.sleep.side_effect = changed
        early.main()
        self.assertEqual(self.http.call_count, 2)
        self.assertNotIn("_reminders", bot.load_state(bot.group_state_file("3.1")))

    def test_midnight(self):
        self.event = (self.event + timedelta(days=1)).replace(hour=0)
        self.now = self.event.timestamp()-930
        os.environ["JOB_STARTED_AT"] = str(int(self.now)-10)
        self.write_snapshot()
        self.stage(restore=True)
        early.main()
        self.assertEqual(self.http.call_count, 2)
        self.assertIn("00:00", self.http.call_args.kwargs["json"]["text"])

    def test_emergency_or_stale_snapshot(self):
        self.stage()
        self.write_snapshot(True)
        early.main()
        self.snapshot.write_text("{}")
        early.main()
        self.sleep.assert_not_called()
        self.http.assert_not_called()

    def test_unknown_and_independent_delivery(self):
        self.stage()
        self.http.side_effect = [requests.ReadTimeout(), self.ok]
        with self.assertRaises(SystemExit):
            early.main()
        state = bot.load_state(bot.group_state_file("3.1"))
        self.assertIn("start:2026-12-25T13:00", state["_delivery_pending"])
        self.assertIn("_reminders", state["_viber"])
        early.main()
        self.assertEqual(self.http.call_count, 2)

    def test_retry_cap_and_switch(self):
        self.stage(retries=2)
        os.environ["VIBER_ENABLED"] = "false"
        self.http.side_effect = requests.ConnectTimeout()
        with self.assertRaises(SystemExit):
            early.main()
        self.http.assert_called_once()
        self.retry.assert_not_called()

    def test_interruption_after_checkpoint(self):
        self.stage()
        self.http.side_effect = [self.ok, KeyboardInterrupt()]
        with self.assertRaises(KeyboardInterrupt):
            early.main()
        state = bot.load_state(bot.group_state_file("3.1"))
        self.assertIn("_reminders", state)
        self.assertNotIn("_reminders", state["_viber"])

    def test_before_and_during_interruption(self):
        self.stage()
        self.change(marker="previous_delivery")
        saved = bot.group_state_file("3.1").read_bytes()
        self.sleep.side_effect = TimeoutError()
        with self.assertRaises(TimeoutError):
            early.main()
        self.http.assert_not_called()
        self.advance(30)
        self.http.side_effect = KeyboardInterrupt()
        with self.assertRaises(KeyboardInterrupt):
            early.main()
        self.assertEqual(bot.group_state_file("3.1").read_bytes(), saved)

    def test_slow_first_group_reserves_next(self):
        self.stage()
        self.stage("5.1")
        def simulate(names, handle):
            if not self.ends:
                self.advance(17)
            self.workers(names, handle)
        with patch("bot.run_platforms", side_effect=simulate), self.assertRaises(SystemExit):
            early.main()
        self.assertNotIn("_reminders", bot.load_state(bot.group_state_file("3.1")))
        self.assertIn("_reminders", bot.load_state(bot.group_state_file("5.1")))

    def test_real_parallel_controllers(self):
        from delivery_worker import run_platforms
        self.stage()
        with (patch("bot.run_platforms", run_platforms),
              patch("delivery_worker.Worker", side_effect=lambda name: DirectWorker(self.mono+60)),
              patch.object(DirectWorker, "close", create=True)):
            early.main()
        state = bot.load_state(bot.group_state_file("3.1"))
        self.assertIn("_reminders", state)
        self.assertIn("_reminders", state["_viber"])

    def test_workflow_order_and_always(self):
        workflow = Path(".github/workflows/schedule.yml").read_text(encoding="utf-8")
        before, after = workflow.split("- name: Finish early reminders")
        self.assertIn("run-group.sh 5.1", before)
        self.assertIn("cancel-in-progress: false", before)
        self.assertIn("timeout --kill-after=3s 105s python -u reminder_timing.py", after)
        for step in ("Prepare publication backup", "Upload publication backup", "Save publication history"):
            condition = after.split("- name: "+step)[1].split("if: ")[1].splitlines()[0]
            self.assertIn("always()", condition)
            self.assertNotIn("success()", condition)

    def test_force_kill_of_local_phase_after_atomic_write(self):
        self.stage()
        # A separate interpreter is terminated during the second fake transport.
        # No cleanup hook or finally in that process can save the first receipt.
        code = """
import sys, time
from unittest.mock import patch
from pathlib import Path
from test_early_wait import DirectWorker, early, bot, delivery, Mock
folder = Path(sys.argv[1])
now = float(sys.argv[2])
bot.group_state_file = lambda group: folder / group
bot.run_platforms = lambda names, handle: [handle(n, DirectWorker(158)) for n in names]
early.monotonic = delivery.monotonic = bot.monotonic = lambda: 130
early.time = delivery.time = lambda: now
def request(*args, **kwargs):
    if 'viber' in kwargs['url']:
        print('blocked', flush=True)
        time.sleep(15)
    return Mock(status_code=200, json=lambda: {'ok': True})
with patch('requests.sessions.Session.request', side_effect=request), patch('bot.datetime', wraps=early.datetime) as clock:
    clock.now.return_value = early.local(now)
    early.main()
"""
        with subprocess.Popen([sys.executable, "-B", "-c", code, str(self.folder), str(self.now+30)],
                              stdout=subprocess.PIPE) as child:
            try:
                with self.assertRaises(subprocess.TimeoutExpired):
                    child.communicate(timeout=3)
            finally:
                child.kill()
                output, _ = child.communicate(timeout=5)
        self.assertIn(b"blocked", output)
        state = bot.load_state(bot.group_state_file("3.1"))
        self.assertIn("_reminders", state)
        self.assertNotIn("_reminders", state["_viber"])

"""Offline reminder delivery, including the process boundary."""
from copy import deepcopy
from datetime import datetime, timedelta
from io import StringIO
from time import monotonic
import unittest
from unittest.mock import Mock, patch

import requests

import bot
from delivery import DeliveryError, Policy, Result
from delivery_worker import Worker


EVENT = datetime(2026, 12, 28, 13, tzinfo=bot.KYIV)


def spawned_send(spec, seconds):
    with patch("bot.datetime", wraps=datetime) as clock, patch("delivery.requests.post") as http:
        clock.now.return_value = EVENT - timedelta(seconds=seconds)
        http.return_value = Mock(status_code=200, json=lambda: {"ok": True})
        bot.send_telegram(spec, "fake", "fake")
        return http.call_args.kwargs["json"]["text"]


class ReminderTimingTests(unittest.TestCase):
    def setUp(self):
        self.now = EVENT - timedelta(seconds=841)
        self.state = {}
        self.policy = Policy(self.state, lambda: None, lambda: self.now.timestamp())
        self.spec = bot.ReminderSpec("start", EVENT.timestamp(), 780, 810, "3.1", "Telegram")
        self.clock = self.enterContext(patch("bot.datetime", wraps=datetime))
        self.clock.now.side_effect = lambda tz: self.now
        self.ok = Mock(status_code=200, json=lambda: {"ok": True, "status": 0})
        self.http = self.enterContext(patch("delivery.requests.post", return_value=self.ok))
        self.sleep = self.enterContext(patch("delivery.sleep", side_effect=self.advance))

    def advance(self, seconds):
        self.now += timedelta(seconds=seconds)

    def publish(self):
        return bot.publish(self.spec, lambda spec: bot.send_telegram(spec, "fake", "fake"),
                           policy=self.policy, history=self.state, event="start:2026-12-28T13:00",
                           version="2026-12-28T13:00", until=EVENT.timestamp())

    def test_boundaries_at_transport(self):
        for seconds, minutes in [(960, None), (901, None), (900, 15), (899, 15),
                                 (840, 14), (1, 1), (0, None), (-1, None)]:
            self.now = EVENT - timedelta(seconds=seconds)
            for group in bot.SUPPORTED_GROUPS:
                for platform in ("Telegram", "Viber"):
                    for kind in ("start", "restore"):
                        with self.subTest(seconds=seconds, group=group, platform=platform, kind=kind):
                            self.http.reset_mock()
                            start = 780 if kind == "start" else 750
                            spec = bot.ReminderSpec(kind, EVENT.timestamp(), start, start + 30, group, platform)
                            tg = platform == "Telegram"
                            send = bot.send_telegram if tg else bot.send_viber
                            options = {"parse_mode": "HTML"} if tg and kind == "restore" else {}
                            if minutes is None:
                                with self.assertRaises(DeliveryError) as caught:
                                    send(spec, "fake", "fake", **options)
                                self.assertEqual(caught.exception.result, Result.SKIPPED)
                                self.http.assert_not_called()
                                continue
                            self.assertEqual(send(spec, "fake", "fake", **options), Result.SENT_TEXT)
                            self.http.assert_called_once()
                            expected = (bot.create_reminder(minutes, 780, 810) if kind == "start"
                                        else bot.create_restore_reminder(minutes, 780, telegram_html=tg))
                            self.assertEqual(self.http.call_args.kwargs["json"]["text"], expected)

    def test_short_retry(self):
        self.http.side_effect = [requests.ConnectTimeout(), self.ok]
        self.assertTrue(self.publish())
        self.sleep.assert_called_once_with(1)
        self.assertEqual([call.kwargs["json"]["text"] for call in self.http.call_args_list],
                         [bot.create_reminder(n, 780, 810) for n in (15, 14)])

    def test_diagnostics(self):
        with patch("sys.stdout", new_callable=StringIO) as output:
            self.assertTrue(self.publish())
            self.now = EVENT
            self.assertFalse(self.publish())
        for field in ("group=3.1", "platform=Telegram", "event=2026-12-28T13:00:00",
                      "target=2026-12-28T12:45:00", "attempt=2026-12-28T12:45:59",
                      "remaining_s=841", "minutes=15", "skip=expired"):
            self.assertIn(field, output.getvalue())
        self.assertNotIn("fake", output.getvalue())
        self.http.assert_called_once()

    def test_retry_budget(self):
        self.policy.deadline = monotonic() + 0.9
        self.http.side_effect = requests.ConnectTimeout()
        with self.assertRaisesRegex(DeliveryError, "DEFERRED"):
            self.publish()
        self.http.assert_called_once()
        self.sleep.assert_not_called()

    def test_source_expires_during_retry(self):
        self.policy.source_expiry["2026-12-28"] = self.now.timestamp() + 0.5
        self.http.side_effect = requests.ConnectTimeout()
        with patch("delivery.time", side_effect=lambda: self.now.timestamp()):
            with self.assertRaisesRegex(DeliveryError, "source expired"):
                self.publish()
        self.sleep.assert_called_once_with(1)
        self.http.assert_called_once()

    def test_retry_wakes_after_event(self):
        self.now = EVENT - timedelta(seconds=2)
        self.http.side_effect = requests.ConnectTimeout()
        self.sleep.side_effect = lambda delay: self.advance(delay + 1)
        self.assertFalse(self.publish())
        self.http.assert_called_once()
        self.assertEqual(self.policy.results, {Result.SKIPPED: 1})
        self.assertEqual(self.state, {})

    def test_unknown_delay_and_refresh(self):
        self.http.side_effect = [requests.ReadTimeout(), self.ok]
        with self.assertRaisesRegex(DeliveryError, "UNKNOWN"):
            self.publish()
        self.advance(179)
        with self.assertRaisesRegex(DeliveryError, "DEFERRED"):
            self.publish()
        self.http.assert_called_once()
        self.advance(1)
        self.assertTrue(self.publish())
        self.assertEqual(self.http.call_count, 2)
        self.assertEqual(self.http.call_args.kwargs["json"]["text"], bot.create_reminder(12, 780, 810))
        self.assertFalse(self.state["_delivery_pending"])

    def test_expiry_in_worker_preserves_unknown(self):
        self.http.side_effect = requests.ReadTimeout()
        with self.assertRaisesRegex(DeliveryError, "UNKNOWN"):
            self.publish()
        pending = deepcopy(self.state)
        self.advance(180)
        self.clock.now.side_effect = lambda tz: EVENT
        self.assertFalse(self.publish())
        self.http.assert_called_once()
        self.assertEqual(self.state, pending)
        self.assertEqual(self.policy.results, {Result.UNKNOWN: 1, Result.SKIPPED: 1})

    def test_midnight_and_deduplication(self):
        self.now = EVENT.replace(hour=23, minute=46)
        for restore in (True, False):
            history = {}
            schedules = {"2026-12-28": [0] * 47 + [int(restore)],
                         "2026-12-29": [int(not restore)] + [0] * 47}
            check = bot.check_restore_reminders if restore else bot.check_reminders
            self.http.reset_mock()
            for _ in range(2):
                check(schedules, history, lambda spec: bot.send_viber(spec, "fake", "fake"),
                      lambda: None, group="5.1", platform="Viber")
            self.http.assert_called_once()
            self.assertIn("00:00", self.http.call_args.kwargs["json"]["text"])
            field = "_restore_reminders" if restore else "_reminders"
            self.assertEqual(history[field]["2026-12-29T00:00"]["status"], "sent")

    def test_spawn(self):
        worker = Worker("Telegram")
        self.addCleanup(worker.close)
        self.assertEqual(worker(spawned_send, self.spec, 840), bot.create_reminder(14, 780, 810))
        with self.assertRaisesRegex(DeliveryError, "SKIPPED"):
            worker(spawned_send, self.spec, 0)

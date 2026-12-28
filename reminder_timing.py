"""One local, opt-in final pass. No source requests or new delivery budgets."""
from copy import deepcopy
from datetime import datetime, timedelta
from hashlib import sha256
import json
import os
from pathlib import Path
from threading import Event, Lock
from time import monotonic, sleep, time
from types import SimpleNamespace

import bot
from admin_alerts import observe, platform_switches
from delivery import DeliveryError, Policy, Result
from state_storage import StateError


LEAD = bot.REMINDER_MINUTES * 60
MAX_WAIT = 60
# Allow process startup and checkpointing. Keep the original, absolute
# platform deadline even across the boundary between Actions steps.
MIN_REMAINING = 5
PLATFORMS = ("Telegram", "Viber")


class Skip(ValueError):
    """Only explicit local reason codes may be included in diagnostics."""


def local(epoch):
    return datetime.fromtimestamp(epoch, bot.KYIV)


def enabled(group):
    env = os.environ
    return (env.get("REMINDER_EARLY_WAIT_ENABLED", "").lower() == "true"
            and env.get("GITHUB_REF") == "refs/heads/main"
            and env.get("GITHUB_RUN_ID", "").isdigit() and env.get("GITHUB_RUN_ATTEMPT") == "1"
            and env.get("RUN_MODE") == "normal" and env.get("RUN_GROUP", "") in ("", "auto", group)
            and group in bot.SUPPORTED_GROUPS
            and (group == bot.DEFAULT_GROUP or env.get("GROUP_5_1_ENABLED", "").lower() == "true"))


def identity(group, name):
    return f'{os.environ["GITHUB_RUN_ID"]}_{os.environ["GITHUB_RUN_ATTEMPT"]}_{group.replace(".", "_")}_{name}'


def path_for(key):
    return Path(os.environ["RUNNER_TEMP"]) / f"early_{key}.json"


def digest(data):
    return sha256(data).hexdigest()


def version(record):
    return digest(json.dumps(record, sort_keys=True, allow_nan=False).encode())


def stage(group, early, policies, state, schedules, expiries, lapka, deadline):
    if not enabled(group):
        return
    for name, events in early.items():
        if not events:
            continue
        try:
            policy = policies[name.lower()]
            if len(events) != 1 or policy.blocked or policy.observation not in (None, "ok"):
                print(f"[EARLY] group={group} platform={name} skip=uncertain_transport")
                continue
            kind, event, ready = events[0]
            date = local(event)
            days = [date.date().isoformat()]
            if date.hour == date.minute == 0:
                days.append((date.date() - timedelta(days=1)).isoformat())
            versions = {}
            for day in days:
                record = state["_official"][day]
                if record["source"] != "official" or record["slots"] != schedules[day]:
                    raise ValueError("unverified")
                versions[day] = version(record)
            key = identity(group, name)
            candidate = dict(key=key, kind=kind, event=event, ready=ready, versions=versions,
                             expires=min(lapka, *(expiries[d] for d in days)), lapka=lapka,
                             deadline=min(deadline, policy.deadline),
                             retries=policy.retries.get(name.lower(), 0))
            raw = json.dumps(candidate, allow_nan=False).encode()
            # Publish the checksum to the next step only after a complete write.
            with path_for(key).open("xb") as stream:
                stream.write(raw)
            with open(os.environ["GITHUB_ENV"], "a", encoding="utf-8") as env:
                print(f"EARLY_{key}={digest(raw)}", file=env)
            print(f"[EARLY] group={group} platform={name} ready={local(ready).isoformat()} "
                  f"target={local(event-LEAD).isoformat()}")
        except Exception as error:
            print(f"[EARLY] group={group} platform={name} skip=stage_{type(error).__name__}")


def load(group, name):
    key = identity(group, name)
    raw = path_for(key).read_bytes()
    if digest(raw) != os.environ[f"EARLY_{key}"]:
        raise Skip("checksum")
    data = json.loads(raw)
    if (data["key"] != key or data["kind"] not in ("start", "restore")
            or not 0 < data["event"] - LEAD - data["ready"] <= MAX_WAIT
            or data["retries"] not in (0, 1, 2)):
        raise Skip("candidate")
    return data


def prepare(group, name, data, state, stop, *, final=False):
    """Repeat the local checks on both sides of the shared wait."""
    now = time()
    event = data["event"]
    delay = max(0, event - LEAD - now)
    deadline = min(stop, data["deadline"])
    if delay > MAX_WAIT or now >= event or (final and delay > 0):
        raise Skip("window")
    if monotonic() + delay + MIN_REMAINING >= deadline:
        raise Skip("budget")
    if now + delay >= data["expires"]:
        raise Skip("source_expired")
    if (not enabled(group) or not platform_switches(os.environ)[name.lower()]
            or name in state.blocked):
        raise Skip("disabled")
    timing = {}
    snapshot = bot.read_lapka_snapshot(os.environ["LAPKA_SNAPSHOT_FILE"], timing=timing)
    _, operator, _ = bot.validate_lapka_data(bot.extract_lapka_queue(snapshot, group), local(now), group)
    if timing["expires"] != data["lapka"] or operator.get("hasEmergency") is not False:
        raise Skip("lapka")
    schedules = {}
    for day, expected in data["versions"].items():
        record = state["_official"][day]
        if version(record) != expected:
            raise Skip("schedule_changed")
        schedules[day] = record["slots"]
    tg = name == "Telegram"
    history = state if tg else state.get("_viber", {})
    chat, token, sender = bot.production_destinations(group, [])
    peer_limit = 0
    peer = {}
    if tg:
        token, sender = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip(), chat
        peer = bot.load_state(bot.group_state_file("5.1" if group == "3.1" else "3.1"))
        if name in peer.blocked:
            raise Skip("peer_history")
        peer_limit = peer.get("_delivery_limits", {}).get("telegram", 0)
    if not token or not sender or history.get("_emergency") is not False:
        raise Skip("configuration_or_emergency")
    key = local(event).strftime("%Y-%m-%dT%H:%M")
    start = data["kind"] == "start"
    if key in history.get("_reminders" if start else "_restore_reminders", {}):
        raise Skip("duplicate")
    if start and bot.recently_published(history, key[:10], local(event).hour * 60 + local(event).minute,
                                        local(now + delay)):
        raise Skip("recent_publication")
    pending = history.get("_delivery_pending", {}).get(f'{data["kind"]}:{key}')
    if pending and (pending["version"] != key or pending["attempts"] >= 2
                    or pending["next"] > now + delay or pending.get("expires") != event):
        raise Skip("pending")
    if max(peer_limit, history.get("_delivery_limits", {}).get(name.lower(), 0)) > now + delay:
        raise Skip("rate_limit")
    return SimpleNamespace(data=data, schedules=schedules, token=token, sender=sender,
                           peer=peer, limit=peer_limit, deadline=deadline)


def wait_once(candidates, stop):
    """All verified slots have half-hour boundaries; only one target can be early."""
    targets = {item["event"] - LEAD for item in candidates}
    if len(targets) != 1:
        print("[EARLY] skip=no_common_target")
        return False
    target = targets.pop()
    started = monotonic()
    delay = max(0, target - time())
    if delay > MAX_WAIT or started + delay + MIN_REMAINING >= stop:
        print("[EARLY] skip=window_or_budget")
        return False
    if delay:
        sleep(delay)
    print(f"[EARLY] target={local(target).isoformat()} planned_s={delay:.3f} "
          f"actual_s={monotonic()-started:.3f}")
    return True


def deliver(group, state, items):
    lock, failed = Lock(), Event()
    path = bot.group_state_file(group)
    observations = {}

    def handle(name, worker):
        item = items[name]
        data = item.data
        tg = name == "Telegram"
        with lock:
            history = deepcopy({k: v for k, v in state.items() if k != "_viber"} if tg
                               else state.get("_viber", {}))

        def checkpoint():
            with lock:
                if failed.is_set():
                    raise StateError("checkpoint blocked")
                if tg:
                    state.update(deepcopy(history))
                else:
                    state["_viber"] = deepcopy(history)
                try:
                    bot.save_state(state, path)
                except Exception:
                    failed.set()
                    raise

        policy = Policy(history if tg else {}, checkpoint, time, item.limit)
        checkpoint.policy = policy
        worker.deadline = min(worker.deadline, item.deadline)
        policy.deadline = worker.deadline
        policy.retries[name.lower()] = data["retries"]
        policy.source_expiry[data["kind"]] = data["expires"]
        restore = data["kind"] == "restore"

        def send(spec):
            if failed.is_set() or spec.event_timestamp != data["event"]:
                raise DeliveryError("invalidated", Result.DEFERRED)
            options = {"parse_mode": "HTML"} if tg and restore else {}
            return worker(bot.send_telegram if tg else bot.send_viber, spec, item.token, item.sender,
                          deadline=policy.deadline, **options)

        try:
            if restore:
                bot.check_restore_reminders(item.schedules, history, send, checkpoint,
                                            group=group, platform=name, telegram_html=tg)
            else:
                bot.check_reminders(item.schedules, history, send, checkpoint, group=group, platform=name)
        except Exception as error:
            print(f"[EARLY] group={group} platform={name} result={getattr(error, 'result', 'error')}")
            failed_delivery.set()
        finally:
            observations[name.lower()] = policy.observation

    failed_delivery = Event()
    bot.run_platforms(list(items), handle)
    if not failed.is_set() and "Telegram" not in state.blocked and any(observations.values()):
        # Record real outcomes without a second probe, notification or admin budget.
        peer = items["Telegram"].peer if "Telegram" in items else {}
        policy = Policy(state, lambda: bot.save_state(state, path), time)
        observe(SimpleNamespace(policy=policy), group, peer, observations, {},
                int(os.environ["GITHUB_RUN_ID"]), record_only=True)
    return not (failed_delivery.is_set() or failed.is_set())


def eligible(group, state, entries, stop, *, final=False):
    items = {}
    for name in entries:
        try:
            data = load(group, name)
            items[name] = prepare(group, name, data, state, stop, final=final)
        except Exception as error:
            reason = str(error) if isinstance(error, Skip) else type(error).__name__
            print(f"[EARLY] group={group} platform={name} skip={reason}")
    return items


def main():
    # Leave headroom before the next two-minute cycle and the backup/sync reserve.
    age = time() - int(os.environ["JOB_STARTED_AT"])
    if not 0 <= age < 110:
        print("[EARLY] skip=job_age")
        return
    stop = monotonic() + min(100, 110 - age)
    pending = {}
    for group in bot.SUPPORTED_GROUPS:
        if not enabled(group):
            continue
        names = [name for name in PLATFORMS if f"EARLY_{identity(group, name)}" in os.environ]
        if names:
            try:
                state = bot.load_state(bot.group_state_file(group))
                pending[group] = eligible(group, state, names, stop)
            except Exception as error:
                print(f"[EARLY] group={group} skip={type(error).__name__}")
    if not wait_once([item.data for items in pending.values() for item in items.values()], stop):
        return
    success = True
    groups = [group for group, entries in pending.items() if entries]
    for index, group in enumerate(groups):
        try:
            state = bot.load_state(bot.group_state_file(group))
            group_stop = stop
            if index + 1 < len(groups):
                # A slow first platform must not consume the next group's window.
                next_items = pending[groups[index + 1]].values()
                group_stop = min(stop, min(item.deadline for item in next_items)) - 2 * MIN_REMAINING
            items = eligible(group, state, pending[group], group_stop, final=True)
            if items and not deliver(group, state, items):
                success = False
        except Exception as error:
            print(f"[EARLY] group={group} error={type(error).__name__}")
            success = False
    if not success:
        raise SystemExit(1)


if __name__ == "__main__":
    main()

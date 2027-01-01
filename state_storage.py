"""Validation and atomic checkpoints for existing publication histories."""
from datetime import date, datetime
import json
import math
import os
from pathlib import Path
import re
from tempfile import NamedTemporaryFile


class StateError(Exception):
    """Safe to log. Never include raw state values."""


class History(dict):
    """Only dictionary entries are serialized, never the read guard or diagnostics."""


def require(condition, field, reason):
    if not condition:
        raise StateError(f"ST_{reason} Некоректна історія ({field})")


def mapping(value, field):
    require(isinstance(value, dict), field, "MAP")
    return value


def day(value):
    try:
        require(isinstance(value, str) and date.fromisoformat(value).isoformat() == value, "дата", "DATE")
    except ValueError:
        raise StateError("ST_DATE_PARSE Некоректна дата історії") from None


def timestamp(value):
    try:
        require(isinstance(value, str) and datetime.fromisoformat(value).tzinfo is not None, "час", "TIME")
    except ValueError:
        raise StateError("ST_TIME_PARSE Некоректний час історії") from None


def interval(value):
    require(isinstance(value, str) and re.fullmatch(r"\d{4}-\d\d-\d\dT(?:[01]\d|2[0-3]):[0-5]\d", value),
            "інтервал", "INTERVAL")
    day(value[:10])


def epoch(value):
    require(type(value) in (int, float) and 0 <= value < 253402300800, "термін", "EPOCH")


def slots(values):
    require(isinstance(values, list) and len(values) == 48
            and all(type(item) is int and item in (0, 1) for item in values), "слоти", "SLOTS")


PLATFORM_KEYS = ("telegram", "telegram_channel", "viber", "viber_channel")
PLATFORM_EVENTS = {f"{key}-{phase}" for key in PLATFORM_KEYS for phase in ("up", "down")}
PLATFORM_ISSUES = ("network", "rate", "token", "target", "config")


DELIVERY_METHODS = ("SENT_PHOTO", "SENT_TEXT", "SENT_FALLBACK")


ADMIN_FIELDS = ("_admin_methods", "_platform_watchdog", "_monitor_watchdog", "_lapka_watchdog")


def validate_shared(state, *, allow_partial=False):
    for key, entry in mapping(state.get("_official", {}), "_official").items():
        day(key)
        mapping(entry, "_official")
        require(entry.get("date", key) == key and entry.get("source", "official") == "official", "_official", "OFFICIAL")
        slots(entry.get("slots"))
        timestamp(entry.get("updated"))
        if "off_minutes" in entry:
            minutes = entry["off_minutes"]
            require(type(minutes) is int and minutes == sum(entry["slots"]) * 30, "off_minutes", "MINUTES")
    try:
        validate_admin(state)
    except StateError:
        if not allow_partial:
            raise
        return {"Admin": "ST_ADMIN"}
    return {}


def validate_admin(state):
    for event, receipt in mapping(state.get("_admin_methods", {}), "_admin_methods").items():
        require(event.startswith("admin:") and event[6:] in (
            "monitor", "monitor-recovery", "lapka", "lapka-recovery", *PLATFORM_EVENTS), "_admin_methods", "ADMIN_EVENT")
        mapping(receipt, "_admin_methods")
        require(receipt.get("delivery_method") == "SENT_TEXT", "delivery_method", "ADMIN_METHOD")
        require(receipt.get("via") in ("telegram", "viber"), "via", "ADMIN_VIA")
        epoch(receipt.get("at"))
    for key, item in mapping(state.get("_platform_watchdog", {}), "_platform_watchdog").items():
        require(key in PLATFORM_KEYS, "_platform_watchdog", "PLATFORM")
        mapping(item, key)
        for name in ("since", "updated"):
            epoch(item.get(name))
        for name in ("alerted", "checked", "attempt"):
            if name in item:
                epoch(item[name])
        if "issue" in item:
            require(item["issue"] in PLATFORM_ISSUES, key, "ISSUE")
            require(type(item.get("failures")) is int and item["failures"] > 0, key, "FAILURES")
            require(type(item.get("cycle")) is int and item["cycle"] >= 0, key, "CYCLE")
        else:
            require(type(item.get("recovering")) is bool, key, "RECOVERING")
        require(item.get("via", "github") in ("telegram", "viber", "github"), key, "VIA")

    for field in ("_monitor_watchdog", "_lapka_watchdog"):
        if field in state:
            record = mapping(state[field], field)
            if "reason" in record:
                require(isinstance(record["reason"], str), field, "REASON")
            for key in ("since", "last_alert_at", "recovered_at", "last_recovery_attempt_at"):
                if key in record:
                    timestamp(record[key])
            if "reported_via" in record:
                require(record["reported_via"] in ("telegram", "viber", "github"), field, "REPORTED")


def validate_delivery(history):
    limits = mapping(history.get("_delivery_limits", {}), "_delivery_limits")
    for key in ("telegram", "viber", "admin", "admin_telegram", "admin_viber"):
        if key in limits:
            epoch(limits[key])
    for event, entry in mapping(history.get("_delivery_pending", {}), "_delivery_pending").items():
        mapping(entry, "_delivery_pending")
        require(type(entry.get("attempts")) is int and entry["attempts"] in (1, 2), "attempts", "ATTEMPTS")
        epoch(entry.get("next"))
        if entry.get("expires") is not None:
            epoch(entry["expires"])
        kind, _, key = event.partition(":")
        version = entry.get("version")
        if kind == "schedule":
            day(key)
            slots(version)
        elif kind in ("start", "restore"):
            interval(key)
            require(version == key, "version", "VERSION")
        elif event == "emergency":
            require(type(version) is bool, "emergency", "EMERGENCY_VERSION")
        elif kind == "admin" and key in PLATFORM_EVENTS:
            epoch(version)
        elif kind == "admin" and key in ("lapka", "monitor", "lapka-recovery", "monitor-recovery"):
            timestamp(version)
        else:
            raise StateError("ST_EVENT Невідома подія _delivery_pending")


def validate_platform(history):
    mapping(history, "платформа")
    dates = set()
    for key, value in history.items():
        if re.fullmatch(r"\d{4}-\d{1,2}-\d{1,2}", key):
            day(key)
            slots(value)
            dates.add(key)
    if "_emergency" in history:
        require(type(history["_emergency"]) is bool, "_emergency", "EMERGENCY")
    if "_emergency_method" in history:
        require("_emergency" in history and history["_emergency_method"] == "SENT_TEXT", "_emergency_method", "EMERGENCY_METHOD")
    for key, record in mapping(history.get("_schedule_publications", {}), "_schedule_publications").items():
        day(key)
        require(key in dates, "відсутній графік публікації", "NO_SCHEDULE")
        mapping(record, "_schedule_publications")
        timestamp(record.get("sent_at"))
        if "delivery_method" in record:
            require(record["delivery_method"] in DELIVERY_METHODS, "delivery_method", "METHOD")
            require("dual_preview" not in record or record["delivery_method"] == "SENT_PHOTO", "dual_preview", "PREVIEW")
        slots(record.get("slots"))
        if "dual_preview" in record:
            preview = mapping(record["dual_preview"], "dual_preview")
            day(preview.get("date"))
            slots(preview.get("slots"))
    for field in ("_reminders", "_restore_reminders"):
        for key, record in mapping(history.get(field, {}), field).items():
            interval(key)
            mapping(record, field)
            require(record.get("status") in ("sent", "suppressed"), field, "REMINDER")
            timestamp(record.get("at"))
            if "delivery_method" in record:
                require(record["status"] == "sent" and record["delivery_method"] == "SENT_TEXT", "delivery_method", "REMINDER_METHOD")
    validate_delivery(history)
    require(dates or "_emergency" in history or history.get("_delivery_pending") or history.get("_delivery_limits")
            or history.get("_reminders") or history.get("_restore_reminders"), "порожня платформа", "EMPTY_PLATFORM")


def validate_state(state, *, allow_partial=False):
    mapping(state, "корінь")
    require(state, "порожній файл", "EMPTY")
    blocked = validate_shared(state, allow_partial=allow_partial)
    platforms = {"Telegram": state}
    if "_viber" in state:
        platforms["Viber"] = state["_viber"]
    for name, history in platforms.items():
        try:
            validate_platform(history)
        except StateError as error:
            if not allow_partial:
                raise
            blocked[name] = str(error)
    require(platforms.keys() - blocked.keys(), "немає достовірної історії", "NO_VALID")
    return blocked


def unique_object(pairs):
    data = dict(pairs)
    require(len(data) == len(pairs), "повтор ключа JSON", "DUPLICATE")
    return data


def finite(value):
    number = float(value)
    require(math.isfinite(number), "число JSON", "NONFINITE")
    return number


def decode(raw):
    try:
        return json.loads(raw.decode("utf-8"), object_pairs_hook=unique_object,
                          parse_float=finite, parse_constant=finite)
    except (ValueError, RecursionError):
        raise StateError("ST_JSON Пошкоджений JSON історії") from None


def read_state(path, *, allow_partial=False):
    try:
        raw = path.read_bytes()
    except OSError as error:
        raise StateError(f"ST_READ Історія недоступна ({type(error).__name__})") from None
    data = decode(raw)
    blocked = validate_state(data, allow_partial=allow_partial)
    state = History(data)
    state.original = raw
    state.blocked = blocked
    return state


def encode(value):
    return json.dumps(value, ensure_ascii=False, allow_nan=False, indent=2).encode("utf-8")


def validate_update(before, state):
    blocked = validate_state(before, allow_partial=True)
    require(validate_state(state, allow_partial=True) == blocked, "зміна доступності історії", "AVAILABILITY")
    if "Admin" in blocked:
        def admin_fields(data):
            return encode({k: data[k] for k in ADMIN_FIELDS if k in data})
        require(admin_fields(before) == admin_fields(state), "ізольований моніторинг", "ADMIN")
    if "Viber" in blocked:
        require(encode(before["_viber"]) == encode(state["_viber"]), "ізольований Viber", "VIBER")
    if "Telegram" in blocked:
        def protected(data):
            return {k: v for k, v in data.items() if k not in ("_viber", "_official")}
        require(encode(protected(before)) == encode(protected(state)), "ізольований Telegram", "TELEGRAM")
    require(before.get("_official", {}).keys() <= state.get("_official", {}).keys(), "втрата кешу", "CACHE")
    for old, new in ((before, state), (before.get("_viber"), state.get("_viber"))):
        if isinstance(old, dict):
            require(isinstance(new, dict) and old.keys() <= new.keys() | {
                "_delivery_pending", "_delivery_limits", "_monitor_watchdog", "_lapka_watchdog"
            }, "втрата історії", "LOSS")


def save_checkpoint(state, path):
    temporary = None
    try:
        original = getattr(state, "original", None)
        if original is None:
            original = path.read_bytes()
        before = decode(original)
        validate_update(before, state)
        payload = encode(state)
        with NamedTemporaryFile(dir=path.parent, prefix=path.name + ".", suffix=".tmp", delete=False) as out:
            temporary = Path(out.name)
            out.write(payload)
            out.flush()
            os.fsync(out.fileno())
        actual = temporary.read_bytes()
        require(actual == payload and decode(actual) == state, "перевірка запису", "VERIFY")
        require(path.read_bytes() == original, "файл змінено після читання", "CHANGED")
        temporary.replace(path)
        temporary = None
        if isinstance(state, History):
            state.original = payload
    except (OSError, TypeError, ValueError, RecursionError) as error:
        raise StateError(f"ST_WRITE Помилка запису історії ({type(error).__name__})") from None
    finally:
        if temporary is not None:
            try:
                temporary.unlink(missing_ok=True)
            except OSError:
                print("ST_CLEANUP Не вдалося прибрати тимчасовий файл історії")

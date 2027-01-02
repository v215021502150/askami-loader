#!/usr/bin/env python3
"""
etl_debug_log.py  |  писатель `etl` отладочного журнала и тихий режим загрузчика
=============================================================================
Серия loader_public, блок 1.2. Общий модуль двух программ: `b_sync_altegio.py` (загрузчик) и
`b_calc_metrics.py` (пересчёт метрик). Лежит рядом с ними: задания запускают их из папки `etl`.
Только стандартная библиотека — модуль грузится первым, до пакетов, которые могут печатать
предупреждения при импорте.

ЗАЧЕМ. Загрузчик переезжает в открытое хранилище GitHub, где журнал любого запуска читает кто
угодно. В журнал задания идут только скелет (одна итоговая строка) и код общего провала; весь
ход работы — в наш отладочный журнал `b_debug_log` службой `etl`, меткой `etl`. Ошибки и замечания
по салонам, как и прежде, остаются в журнале загрузок `b_sync_log` — его пишут сами программы.

ВЫКЛЮЧАТЕЛЬ. Переменная окружения `ETL_QUIET`: «1» — тихо; любое иное значение или её отсутствие —
подробно, как раньше (ничего не меняется, писатель не включается, в `b_debug_log` ничего не пишется).
Ставится только в заданиях загрузчика (`.github/workflows/`); при ручном запуске у нас её нет.

ТИХИЙ РЕЖИМ. Программа вызывает `install()` первой строкой после стандартных импортов: `sys.stdout`
и `sys.stderr` подменяются поглотителем, каждая строка идёт писателю. Подмена стоит ДО импорта
`requests` и `supabase`: их предупреждения при импорте уходят в поглотитель, а не в журнал задания.
Настоящий поток (запомненный при подмене) получает ровно две вещи: скелет и строку «провал: <код>».

СКЕЛЕТ — одна строка в конце работы программы:
  загрузчик: «часть k из N · салонов S · успешно U · ошибок E · секунд T»
  пересчёт:  «пересчёт · салонов S · успешно U · ошибок E · секунд T», при полном проходе дальше
             «· снимки пересобраны» либо «· mv_refresh_failed».
Ни названий салонов, ни номеров, ни объёмов строк, ни текстов ошибок, ни начала ключа, ни адреса базы.

КОД ОБЩЕГО ПРОВАЛА — закрытый список `FAIL_CODES`; программа не дошла до салонов либо упала вся:
в настоящий поток уходит «провал: <код>», выход 1. Расшифровки — у констант ниже. Текст причины
уходит писателю (поглотитель принял его вместе с остальным выводом).

ПИСАТЕЛЬ. Образец — `server/lib/debug-log.ts`: пишет, только когда журнал включён
(`b_debug_log_state`: enabled_forever либо enabled_until в будущем; состояние читается при старте и
не чаще раза в 15 с, прочитать не вышло — считается выключенным); метка из `b_debug_log_mute` не
пишется (список не прочитался — не гасится ничего); строки копятся и сбрасываются пачкой каждые 2 с
либо по 100 строк, обязательно при завершении; сбой вставки — пачка тихо бросается, наружу не
выходит ни одно исключение. До появления клиента базы строки копятся в памяти (потолок
`PENDING_MAX`) и сбрасываются, когда клиент появился; не появился — бросаются.
Запись: service='etl', payload {tag='etl', program, run_id, [part], company_id, line}. Метка одна,
карточки метки нет: решения владельца о её хранении или гашении нет.
=============================================================================
"""

import atexit
import datetime
import io
import os
import re
import sys
import threading
import time
import traceback

SERVICE = "etl"
TAG = "etl"

FLUSH_INTERVAL_SEC = 2.0     # сброс пачки по таймеру (как у серверного писателя)
BATCH_MAX = 100              # сброс по набору пачки
STATE_REFRESH_SEC = 15.0     # состояние журнала читается не чаще
PENDING_MAX = 1000           # потолок строк в памяти (в том числе до появления клиента базы)
LINE_MAX = 4000              # длиннее строка обрезается
FINAL_FLUSH_TIMEOUT_SEC = 15.0   # завершение не ждёт зависшую базу дольше

# Закрытый список кодов общего провала (строка «провал: <код>», выход 1).
FAIL_CODES = {
    "no_db_keys":     "нет SUPABASE_URL или SUPABASE_KEY",
    "db_unreachable": "база не ответила",
    "bad_part":       "неверное значение SYNC_PART",
    "clear_refused":  "просьба стереть данные салона из задания GitHub Actions",
    "no_companies":   "отобранных салонов нет, и это не случай «все отобранные вне обмена»",
    "crash":          "необработанное исключение",
    "interrupted":    "прерывание",
    "no_packages":    "не установлен пакет, без которого программа не запускается",
    "no_shared_file": "общий файл правил из shared/ не найден или негоден",
}

# Признак пересборки общих снимков в скелете пересчёта при сбое пересборки.
MV_REFRESH_FAILED = "mv_refresh_failed"
MV_REFRESHED_TEXT = "снимки пересобраны"

_DECOR_CHARS = set("═━─╔╗╚╝║ \t")

_lock = threading.Lock()          # буфер и состояние писателя
_flush_lock = threading.Lock()    # сбросы идут по одному
_wake = threading.Event()

_quiet = False
_active = False
_real_out = None
_program = None
_part = None
_company = None
_run_id = None
_client = None
_pending = []
_thread = None

_state_known = False
_state_at = 0.0
_enabled_forever = False
_enabled_until = None
_muted = set()

_out_sink = None
_err_sink = None


# =============================================================================
# Выключатель и настоящий поток
# =============================================================================

def is_quiet():
    """Включён ли тихий режим (install() прошёл при ETL_QUIET=1)."""
    return _quiet


def _say(text):
    """Одна строка в настоящий поток: при тихом режиме — в запомненный, иначе в обычный вывод."""
    try:
        if _quiet and _real_out is not None:
            _real_out.write(text + "\n")
            _real_out.flush()
        else:
            print(text)
    except Exception:
        pass


def fail(code):
    """Строка «провал: <код>» в настоящий поток. Выход делает вызывающий (sys.exit(1))."""
    if code not in FAIL_CODES:
        code = "crash"
    _say(f"провал: {code}")


def skeleton_sync(part_k, part_n, salons, ok_count, error_count, seconds):
    """Скелет загрузчика: одна строка в конце работы."""
    _say(f"часть {part_k} из {part_n} · салонов {salons} · успешно {ok_count} · "
         f"ошибок {error_count} · секунд {int(round(seconds))}")


def skeleton_calc(salons, ok_count, error_count, seconds, mv_state=None):
    """Скелет пересчёта. mv_state: True — снимки пересобраны, False — сбой пересборки,
    None — пересборка не шла (названные салоны, сухой прогон, нет досчитанных)."""
    tail = ""
    if mv_state is True:
        tail = f" · {MV_REFRESHED_TEXT}"
    elif mv_state is False:
        tail = f" · {MV_REFRESH_FAILED}"
    _say(f"пересчёт · салонов {salons} · успешно {ok_count} · ошибок {error_count} · "
         f"секунд {int(round(seconds))}{tail}")


# =============================================================================
# Контекст строки
# =============================================================================

def set_part(part_k, part_n):
    """Часть прогона «k/N» (у загрузчика); попадает в каждую строку журнала."""
    global _part
    _part = f"{part_k}/{part_n}"


def set_company(company_id):
    """Номер (наш) салона, который обрабатывается сейчас; None — вне салона."""
    global _company
    _company = company_id


def attach_client(client):
    """Клиент базы, уже созданный программой. С этого момента накопленное можно сбросить."""
    global _client, _state_known, _state_at
    if not _active:
        return
    with _lock:
        _client = client
        _state_known = False
        _state_at = 0.0
    _wake.set()
    _ensure_thread()


# =============================================================================
# Поглотитель вывода
# =============================================================================

class _Sink(io.TextIOBase):
    """Заменяет sys.stdout и sys.stderr: каждая законченная строка уходит писателю."""
    encoding = "utf-8"
    errors = "replace"

    def __init__(self):
        super().__init__()
        self._carry = ""

    def writable(self):
        return True

    def isatty(self):
        return False

    def flush(self):
        pass

    def write(self, text):
        try:
            if not isinstance(text, str):
                text = text.decode("utf-8", "replace") if isinstance(text, (bytes, bytearray)) else str(text)
            self._carry += text
            if "\n" in self._carry:
                parts = self._carry.split("\n")
                self._carry = parts.pop()
                for line in parts:
                    _emit_line(line)
        except Exception:
            pass
        return len(text) if isinstance(text, str) else 0

    def drain(self):
        """Недописанная строка без перевода строки — тоже строка."""
        carry, self._carry = self._carry, ""
        if carry:
            _emit_line(carry)


def _emit_line(line):
    line = line.rstrip("\r")
    if not line.strip():
        return
    if all(ch in _DECOR_CHARS for ch in line):
        return    # рамки из «═», «─»: в журнале базы шумят, смысла в них нет
    if len(line) > LINE_MAX:
        line = line[:LINE_MAX] + "…"
    _enqueue(line)


def _enabled_now():
    if _enabled_forever:
        return True
    if _enabled_until is None:
        return False
    return _enabled_until > datetime.datetime.now(datetime.timezone.utc)


def _enqueue(line):
    try:
        with _lock:
            if not _active:
                return
            if _client is not None and _state_known:
                if not _enabled_now() or TAG in _muted:
                    return
            if len(_pending) >= PENDING_MAX:
                return
            payload = {"tag": TAG, "program": _program, "run_id": _run_id}
            if _part is not None:
                payload["part"] = _part
            payload["company_id"] = _company
            payload["line"] = line
            _pending.append(payload)
            full = len(_pending) >= BATCH_MAX
        if full:
            _wake.set()
        _ensure_thread()
    except Exception:
        pass


# =============================================================================
# Состояние журнала и сброс пачки
# =============================================================================

_TS_RE = re.compile(
    r"^(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?\s*"
    r"(Z|[+-]\d{2}(?::?\d{2})?)?$")


def _parse_ts(value):
    """Время из ответа базы → aware datetime (UTC, если пояса нет); не разобралось — None."""
    if isinstance(value, datetime.datetime):
        return value if value.tzinfo else value.replace(tzinfo=datetime.timezone.utc)
    if not value or not isinstance(value, str):
        return None
    m = _TS_RE.match(value.strip())
    if not m:
        return None
    year, month, day, hour, minute, second = (int(m.group(i)) for i in range(1, 7))
    micro = int((m.group(7) or "0")[:6].ljust(6, "0"))
    tz = datetime.timezone.utc
    zone = m.group(8)
    if zone and zone != "Z":
        sign = -1 if zone[0] == "-" else 1
        digits = zone[1:].replace(":", "")
        offset = datetime.timedelta(hours=int(digits[:2]),
                                    minutes=int(digits[2:4] or 0))
        tz = datetime.timezone(sign * offset)
    return datetime.datetime(year, month, day, hour, minute, second, micro, tzinfo=tz)


def _refresh_state(force=False):
    """Состояние журнала и список погашенных меток — не чаще раза в STATE_REFRESH_SEC.
    Состояние не прочиталось — журнал считается выключенным (как у сервера); список погашенных
    не прочитался — не гасится ничего (отказ открыт, как у сервера)."""
    global _state_known, _state_at, _enabled_forever, _enabled_until, _muted
    client = _client
    if client is None:
        return
    now = time.monotonic()
    if not force and _state_known and now - _state_at < STATE_REFRESH_SEC:
        return
    _state_at = now
    forever, until = False, None
    try:
        resp = (client.table("b_debug_log_state")
                .select("enabled_until,enabled_forever").eq("id", 1).execute())
        rows = getattr(resp, "data", None) or []
        row = rows[0] if rows else {}
        forever = bool(row.get("enabled_forever"))
        until = _parse_ts(row.get("enabled_until"))
    except Exception:
        forever, until = False, None
    muted = set()
    try:
        resp = client.table("b_debug_log_mute").select("tag").execute()
        muted = {r.get("tag") for r in (getattr(resp, "data", None) or []) if r.get("tag")}
    except Exception:
        muted = set()
    with _lock:
        _enabled_forever, _enabled_until, _muted = forever, until, muted
        _state_known = True


def flush(final=False):
    """Сбрасывает накопленное одной или несколькими пачками. Наружу не бросает ничего.
    final=True — завершение: без клиента базы накопленное бросается."""
    try:
        with _flush_lock:
            if _client is None and not final:
                return
            _refresh_state()
            with _lock:
                batch = list(_pending)
                del _pending[:]
                client = _client
                enabled = _client is not None and _enabled_now() and TAG not in _muted
            if not batch or client is None or not enabled:
                return
            for start in range(0, len(batch), BATCH_MAX):
                rows = [{"service": SERVICE, "payload": p} for p in batch[start:start + BATCH_MAX]]
                try:
                    client.table("b_debug_log").insert(rows).execute()
                except Exception:
                    return    # сбой вставки: пачка и остаток брошены тихо, загрузку не роняем
    except Exception:
        pass


def _flush_loop():
    while True:
        _wake.wait(FLUSH_INTERVAL_SEC)
        _wake.clear()
        try:
            flush()
        except Exception:
            pass


def _ensure_thread():
    global _thread
    if _thread is not None or not _active:
        return
    try:
        with _lock:
            if _thread is not None:
                return
            t = threading.Thread(target=_flush_loop, name="etl-debug-log", daemon=True)
            _thread = t
        t.start()
    except Exception:
        pass


def flush_final():
    """Последний сброс: дописывает недописанные строки и отдаёт пачку. Ждёт не дольше
    FINAL_FLUSH_TIMEOUT_SEC; зовётся и явно (перед выходом программы), и из atexit."""
    if not _active:
        return
    try:
        for sink in (_out_sink, _err_sink):
            if sink is not None:
                sink.drain()
        try:
            t = threading.Thread(target=flush, kwargs={"final": True}, daemon=True)
            t.start()
            t.join(FINAL_FLUSH_TIMEOUT_SEC)
        except RuntimeError:
            flush(final=True)    # поток уже не создать (завершение интерпретатора)
    except Exception:
        pass


# =============================================================================
# Установка, необработанное исключение, обёртка main()
# =============================================================================

def _emit_trace(exc_type, exc, tb):
    try:
        text = "".join(traceback.format_exception(exc_type, exc, tb))
        for line in text.splitlines():
            _emit_line(line)
    except Exception:
        pass


def _excepthook(exc_type, exc, tb):
    """Необработанное исключение (тихий режим): трасса — писателю, в настоящий поток — код."""
    _emit_trace(exc_type, exc, tb)
    fail("interrupted" if issubclass(exc_type, KeyboardInterrupt) else "crash")
    flush_final()


def install(program):
    """Зовётся первой строкой программы после стандартных импортов. program — «sync» либо «calc».
    ETL_QUIET не «1» — ничего не делает. Иначе подменяет sys.stdout и sys.stderr поглотителем
    и ставит перехват необработанного исключения."""
    global _quiet, _active, _real_out, _program, _run_id, _out_sink, _err_sink
    _program = program
    if os.environ.get("ETL_QUIET", "").strip() != "1":
        return False
    if _active:
        return True
    _run_id = os.environ.get("GITHUB_RUN_ID", "").strip() or None
    _real_out = sys.stdout
    _out_sink, _err_sink = _Sink(), _Sink()
    sys.stdout, sys.stderr = _out_sink, _err_sink
    sys.excepthook = _excepthook
    atexit.register(flush_final)
    _quiet = True
    _active = True
    return True


def guarded(fn):
    """Обёртка main(): последняя пачка уходит при любом выходе (в том числе sys.exit в любой
    ветке). В тихом режиме необработанное исключение и прерывание не печатают трассу: трасса
    — писателю, в настоящий поток — «провал: crash» либо «провал: interrupted», выход 1. В
    подробном режиме исключение летит дальше, как раньше."""
    def wrapper(*args, **kwargs):
        try:
            return fn(*args, **kwargs)
        except SystemExit:
            raise
        except BaseException as exc:
            if not _quiet:
                raise
            _emit_trace(type(exc), exc, exc.__traceback__)
            fail("interrupted" if isinstance(exc, KeyboardInterrupt) else "crash")
            raise SystemExit(1)
        finally:
            flush_final()
    wrapper.__name__ = getattr(fn, "__name__", "main")
    wrapper.__doc__ = getattr(fn, "__doc__", None)
    wrapper.__wrapped__ = fn
    return wrapper

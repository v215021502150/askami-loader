#!/usr/bin/env python3
"""
=============================================================================
b_calc_metrics.py  |  Расчёт RFM / Churn / LTV метрик
=============================================================================
Читает данные из Supabase (b_visit, b_visit_service, b_transaction),
считает метрики на Python, пишет в b_client_metrics,
обновляет сводные поля в b_client.

Запускается отдельно от загрузки данных (b_sync_altegio.py).
Можно запускать сколько угодно раз — идемпотентно.

Метрики на каждого клиента:
  • Базовая активность   — first/last visit, recency, visits, no-show rate
  • Интервалы            — avg, median, last gap, trend (growing/shrinking/stable/single)
  • Чек                  — avg, last, trend
  • Топ-услуга           — самая часто заказываемая услуга
  • Топ-мастер           — мастер с максимальным числом визитов
  • Разнообразие         — кол-во уникальных услуг
  • RFM                  — R/F/M квинтили 1-5 + текстовый сегмент
  • Churn score          — 0-100 (50% recency + 30% тренд + 20% noshow)
  • Churn risk           — low / medium / high / churned
  • Expected next visit  — дата следующего ожидаемого визита
  • Days overdue         — на сколько дней просрочен
  • LTV actual           — факт потраченного (из b_transaction)
  • LTV predicted 12m    — прогноз на 12 месяцев (модель затухания)

v2: добавлены calc_agg_* — заполнение b_agg_* таблиц после расчёта метрик.

Обязательные переменные окружения:
  SUPABASE_URL    https://[ref].supabase.co
  SUPABASE_KEY    service_role key
  ALTEGIO_ID      ID компании в Altegio (= company_id в Supabase)

Опциональные:
  CALC_DRY_RUN    1 = считаем, но в Supabase не пишем
  SB_BATCH        размер батча upsert (default: 500)
  ETL_QUIET       1 = тихий режим (серия loader_public, блок 1.2): в журнал задания идут только
                  итоговая строка и код общего провала, ход работы — в отладочный журнал b_debug_log
                  службой etl; иное значение — подробный вывод, как раньше (устройство —
                  etl/etl_debug_log.py; ставится только в заданиях загрузчика)
=============================================================================
"""

import os, sys, time, json, datetime, math, traceback, re, bisect

# Писатель `etl` и тихий режим (etl/etl_debug_log.py). Подключается ПЕРВЫМ, до supabase: при
# ETL_QUIET=1 здесь же подменяются sys.stdout и sys.stderr, и предупреждения пакета при импорте
# уходят в отладочный журнал, а не в журнал задания. Путь к модулю — от файла программы.
_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)
import etl_debug_log
etl_debug_log.install("calc")

import statistics as _stats
from typing import Dict, List, Optional, Any

# ── зависимости ──────────────────────────────────────────────────────────────
try:
    from supabase import create_client, Client as SupabaseClient
except ImportError:
    print("FATAL: pip install supabase")
    etl_debug_log.fail("no_packages")
    sys.exit(1)

# =============================================================================
# CONFIG
# =============================================================================

# Числа правила риска ухода (множитель среднего промежутка и нижний предел в днях
# для ступеней medium/high/churned) — один хозяин: shared/churn-risk-rule.json
# (ARCH-075 FR-26). Читает их ночной расчёт; в этом файле чисел правила нет.
# Путь считается от папки самого скрипта: задания берут весь репозиторий,
# рабочая папка — etl.
CHURN_RISK_RULE_PATH = os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "..", "shared", "churn-risk-rule.json"
)


def _load_churn_risk_rule(path: str) -> Dict[str, Dict[str, float]]:
    """Читает и проверяет файл правила риска; любой изъян — FATAL и выход."""
    try:
        with open(path, "r", encoding="utf-8") as fh:
            raw = json.load(fh)
    except FileNotFoundError:
        print(f"FATAL: нет файла правила риска ухода: {path}")
        sys.exit(1)
    except (OSError, ValueError) as e:
        print(f"FATAL: файл правила риска ухода не читается ({path}): {e}")
        sys.exit(1)
    if not isinstance(raw, dict):
        print(f"FATAL: файл правила риска ухода ({path}) — не объект")
        sys.exit(1)
    rule: Dict[str, Dict[str, float]] = {}
    for step in ("medium", "high", "churned"):
        entry = raw.get(step)
        if not isinstance(entry, dict):
            print(f"FATAL: в файле правила риска ухода нет ступени '{step}' ({path})")
            sys.exit(1)
        vals: Dict[str, float] = {}
        for key in ("multiplier", "min_days"):
            v = entry.get(key)
            if (isinstance(v, bool) or not isinstance(v, (int, float))
                    or not math.isfinite(v) or v <= 0):
                print(f"FATAL: у ступени '{step}' в файле правила риска ухода {key} должно быть конечным числом больше нуля ({path})")
                sys.exit(1)
            vals[key] = float(v)
        rule[step] = vals
    for key in ("multiplier", "min_days"):
        if not (rule["medium"][key] < rule["high"][key] < rule["churned"][key]):
            print(f"FATAL: в файле правила риска ухода {key} должен строго расти от medium к high и churned ({path})")
            sys.exit(1)
    return rule


try:
    CHURN_RISK_RULE = _load_churn_risk_rule(CHURN_RISK_RULE_PATH)
except SystemExit:
    etl_debug_log.fail("no_shared_file")    # код общего провала; причину уже напечатала функция
    raise

SB_URL           = os.getenv("SUPABASE_URL", "").strip()
SB_KEY           = os.getenv("SUPABASE_KEY", "").strip()
DRY_RUN          = os.getenv("CALC_DRY_RUN", "0") == "1"
GH_RUN_ID        = os.getenv("GITHUB_RUN_ID", "")
SB_BATCH         = int(os.getenv("SB_BATCH", "500"))
# "all" — все компании из b_company, или "1,2,3" — конкретные company_id
CALC_COMPANIES   = os.getenv("CALC_COMPANIES", "all").strip()

# Глобальное состояние
_SYNC_LOG_ID: Optional[int] = None

# Коды посещаемости Altegio
# Состоявшийся визит = клиент ПРИШЁЛ (attendance = 1). Подтверждённая запись (2) —
# это ещё намерение, а не факт: сужено серией visit_completed_unification (решение 1.1).
# Зеркало в БД — b_visit.is_appeared. Не путать с b_visit.is_completed (1,2) — он
# остаётся широким для подсказок «что клиент обычно берёт».
ATTENDANCE_COMPLETED = {1}      # 1 = пришёл
ATTENDANCE_NOSHOW    = {-1}     # -1 = не пришёл

# Аналитика Мессенджера (ARCH-034) — пороги и окна
# Единый порог «медленно» 15 мин (I-9). КОПИЯ общего MESSENGER_SLOW_REPLY_SEC
# (shared/constants/messenger-metrics.ts) — Python импортировать его не может.
# При правке порога — править ОБА места, иначе светофор Пульса и колонка витрины разъедутся.
MESSENGER_REPLY_THRESHOLD_SEC = 15 * 60
MESSENGER_STITCH_WINDOW_SEC   = 48 * 3600   # окно сшивки вход→ответ [D, D+48ч] (ARCH-034 БЛОКЕР 1)
MESSENGER_RECOMPUTE_DAYS      = 3           # инкремент вчера + хвост: пересчитываем последние 3 локальных дня
MESSENGER_BACKFILL_DAYS       = 14          # самолечащееся окно: до N самых поздних ещё не
                                            # посчитанных дней за ночь — витрина постепенно
                                            # догоняет начало переписки (решение владельца 1.2,
                                            # самотемп вместо разового скрипта). Фронт идёт сверху
                                            # вниз — свежая история наполняется первой. Тюнинг:
                                            # больше = быстрее сходимость, тяжелее ночь. При
                                            # реальном заделе одного из наших салонов ~138 дней: 14/ночь ≈ 10
                                            # ночей до начала, существенные май/июнь — за ~4 ночи.
                                            # При 100+ салонах держим скромным (бэкфилл нужен лишь
                                            # компаниям с длинной непосчитанной историей, разово).
# Окно тишины «пока никто не отвечал» (ARCH-068 FR-27), минуты. ВТОРАЯ ЗАПИСЬ
# AMI_DUTY.NOBODY_QUIET_MIN (server/lib/defaults.ts) — Python импортировать её не может.
# Правится вместе с ней, иначе «пока никто не отвечал» в отчёте и правило дежурства будут
# мерить разные полчаса (флаг 2 ARCH-068).
MESSENGER_ALONE_QUIET_MIN     = 30
# Запас по времени отметки черновика Ами (FR-26): ссылку на отправленное сообщение ставит та же
# ручка отправки сразу после записи сообщения, поэтому `resolved_at` черновика не раньше
# `event_at` сообщения и позже него на мгновения. Запас лишь страхует верхнюю границу выборки.
MESSENGER_COPILOT_LINK_SLACK_SEC = 3600

# =============================================================================
# LOGGER
# =============================================================================

_LOG: List[Dict] = []
_ERRORS = _WARNINGS = 0
W = 74

def _ts() -> str:
    return datetime.datetime.now().strftime("%H:%M:%S.%f")[:-3]

def _rec(level, phase, msg, **kw):
    e = {"ts": _ts(), "level": level, "phase": phase, "msg": msg, **kw}
    _LOG.append(e)
    return e

def hdr(t):
    print(f"\n{'═'*W}\n  {t}\n{'═'*W}"); _rec("HDR","–",t)

def section(t):
    print(f"\n  {'─'*68}\n  {t}\n  {'─'*68}")

def log_phase(n, t):
    print(f"\n{'━'*W}\n  PHASE {n}: {t}\n{'━'*W}"); _rec("PHASE",f"p{n}",t)

def info(ph, msg, **kw):
    _rec("INFO",ph,msg,**kw)
    x = ("  "+"  ".join(f"{k}={v}" for k,v in kw.items())) if kw else ""
    print(f"  [{_ts()}] ·  {msg}{x}")

def ok(ph, msg, **kw):
    _rec("OK",ph,msg,**kw)
    x = ("  "+"  ".join(f"{k}={v}" for k,v in kw.items())) if kw else ""
    print(f"  [{_ts()}] ✅ {msg}{x}")

def note(ph, msg, **kw):
    """Уведомление: данных нет, и это норма для нового или тихого салона.
    В отличие от warn() НЕ увеличивает _WARNINGS — иначе сигнал «загрузка с
    оговорками» горит у салона, который просто ещё не работал. Текст всё равно
    попадает в _LOG и в error_details под меткой [NOTE].
    Зеркалит b_sync_altegio.note — общего модуля у двух загрузчиков нет."""
    _rec("NOTE",ph,msg,**kw)
    x = ("  "+"  ".join(f"{k}={v}" for k,v in kw.items())) if kw else ""
    print(f"  [{_ts()}] NOTE {msg}{x}")

def warn(ph, msg, **kw):
    global _WARNINGS; _WARNINGS += 1
    _rec("WARN",ph,msg,**kw)
    x = ("  "+"  ".join(f"{k}={v}" for k,v in kw.items())) if kw else ""
    print(f"  [{_ts()}] ⚠️  {msg}{x}")

def err(ph, msg, **kw):
    global _ERRORS; _ERRORS += 1
    _rec("ERR",ph,msg,**kw)
    x = ("  "+"  ".join(f"{k}={v}" for k,v in kw.items())) if kw else ""
    print(f"  [{_ts()}] ❌ {msg}{x}")

def sb_log(ph, table, op, n, ms):
    icon = "🟢" if n > 0 else "⬜"
    _rec("SB",ph,f"{op} {table}",rows=n,ms=round(ms))
    print(f"  [{_ts()}] {icon} SB  {op:<12} {table:<28} rows={n:<6}  {ms:>5.0f}ms")

def dry_log(ph, msg):
    _rec("DRY",ph,msg)
    print(f"  [{_ts()}] 🔵 DRY  {msg}")

def now_iso() -> str:
    return datetime.datetime.utcnow().isoformat()

# =============================================================================
# SUPABASE HELPERS
# =============================================================================

def sb_fetch_all(client: SupabaseClient, ph: str, table: str,
                 company_id: int, select: str,
                 order_by: List[str]) -> List[dict]:
    """Читает таблицу постранично (PostgREST лимит = 1000 строк).

    order_by обязателен: колонки, дающие уникальный порядок внутри салона. Без порядка
    страницы .range() пропускают и повторяют строки — живой замер 2026-09-18 на базе
    разработки: b_visit одного салона, 10921 строка, уникальных 8399."""
    if not order_by:
        raise ValueError(f"sb_fetch_all({table}): не задан порядок чтения order_by")
    all_rows, offset, PAGE = [], 0, 1000
    while True:
        t0 = time.monotonic()
        try:
            q = (client.table(table)
                 .select(select)
                 .eq("company_id", company_id))
            for col in order_by:
                q = q.order(col)
            resp = q.range(offset, offset + PAGE - 1).execute()
        except Exception as e:
            err(ph, f"Ошибка чтения {table} offset={offset}: {e}")
            break
        ms   = (time.monotonic() - t0) * 1000
        rows = resp.data or []
        sb_log(ph, table, f"SELECT [{offset}..{offset+len(rows)-1}]", len(rows), ms)
        all_rows.extend(rows)
        if len(rows) < PAGE:
            break
        offset += PAGE
    return all_rows


def sb_count(client: SupabaseClient, ph: str, table: str,
             company_id: int, key_col: str) -> Optional[int]:
    """Число строк салона в таблице одним запросом счёта (count="exact", одна строка в ответе).

    pain_fixes Block 4.3: предохранитель полноты перед разрушительным шагом — постраничное
    чтение, тихо вернувшее меньше строк, чем лежит в базе, ошибки не пишет. Счёт снимается
    до чтения; прочитано меньше — чтение неполно (это предупреждение пишет читатель, не здесь).

    None — счёт не удался: запрос упал или ответ пришёл без числа. Оба случая — ОШИБКА прогона
    (err): прогон салона кончается статусом failed, как при всякой ошибке (sync_log_finish).
    Читатели трактуют None как «не проверено» и разрушительный шаг пропускают. Прежде отказ
    шёл предупреждением, а пустой ответ — молча, и прогон считался успешным (серия
    salons20_fixes, блок 3.3, долг P3N)."""
    t0 = time.monotonic()
    try:
        resp = (client.table(table)
                .select(key_col, count="exact")
                .eq("company_id", company_id)
                .limit(1)
                .execute())
    except Exception as e:
        err(ph, f"Счёт строк {table} не удался: {e}")
        return None
    n = resp.count
    sb_log(ph, table, "COUNT", n or 0, (time.monotonic() - t0) * 1000)
    if n is None:
        err(ph, f"Счёт строк {table} не удался: ответ без числа строк")
        return None
    return int(n)


def sb_upsert_batch(client: SupabaseClient, ph: str, table: str,
                    rows: List[dict], on_conflict: str = "",
                    on_batch_done=None) -> int:
    if not rows:
        return 0
    if DRY_RUN:
        dry_log(ph, f"SKIP upsert {table} ({len(rows)} rows)")
        return len(rows)

    total, n_batches = 0, math.ceil(len(rows) / SB_BATCH)
    for b in range(n_batches):
        batch = rows[b * SB_BATCH : (b+1) * SB_BATCH]
        t0 = time.monotonic()
        try:
            q    = client.table(table).upsert(batch, on_conflict=on_conflict or None)
            resp = q.execute()
            ms   = (time.monotonic() - t0) * 1000
            n    = len(resp.data) if resp.data else len(batch)
            sb_log(ph, table, f"UPSERT b{b+1}/{n_batches}", n, ms)
            total += n
            if on_batch_done:
                on_batch_done(b + 1, total)
        except Exception as e:
            err(ph, f"upsert error {table} batch {b+1}: {e}")
    return total


def sb_update_batch(client: SupabaseClient, ph: str, table: str,
                    rows: List[dict], match_col: str,
                    match_col2: Optional[str] = None) -> int:
    """UPDATE по одному или двум ключевым полям."""
    if not rows or DRY_RUN:
        if rows and DRY_RUN:
            dry_log(ph, f"SKIP update {table} ({len(rows)} rows)")
        return len(rows) if DRY_RUN else 0

    total = 0
    for i, row in enumerate(rows):
        t0 = time.monotonic()
        try:
            q = client.table(table).update(row).eq(match_col, row[match_col])
            if match_col2:
                q = q.eq(match_col2, row[match_col2])
            resp = q.execute()
            ms   = (time.monotonic() - t0) * 1000
            n    = len(resp.data) if resp.data else 1
            total += n
        except Exception as e:
            err(ph, f"update error {table} row {i}: {e}")
    return total

# =============================================================================
# МЕТРИЧЕСКИЕ ВЫЧИСЛЕНИЯ
# =============================================================================

def _interval_trend(gaps: List[int]) -> str:
    """
    Тренд частоты визитов по интервалам между ними.
    growing  — клиент ходит реже (интервалы растут)
    shrinking — клиент ходит чаще (интервалы сокращаются)
    stable   — без изменений
    single   — только один интервал
    """
    if len(gaps) < 2:
        return "single" if len(gaps) == 1 else "stable"
    first_half  = gaps[:len(gaps)//2]
    second_half = gaps[len(gaps)//2:]
    avg_first  = sum(first_half)  / len(first_half)
    avg_second = sum(second_half) / len(second_half)
    delta = avg_second - avg_first
    if abs(delta) < avg_first * 0.15:
        return "stable"
    return "growing" if delta > 0 else "shrinking"


def _check_trend(amounts: List[float]) -> str:
    """up / down / stable — по последним 3 чекам."""
    if len(amounts) < 2:
        return "stable"
    tail = amounts[-3:]
    if len(tail) < 2:
        return "stable"
    delta = tail[-1] - tail[0]
    base  = tail[0] or 1
    if abs(delta / base) < 0.1:
        return "stable"
    return "up" if delta > 0 else "down"


def _ltv_predicted(recency: int, avg_itv: Optional[float],
                   avg_chk: float) -> float:
    """
    Модель затухания: visits_per_year × e^(-recency / 2×avg_itv) × avg_chk
    Интуиция: чем дольше клиент не был, тем ниже вероятность что вернётся.
    """
    if not avg_itv or not avg_chk:
        return 0.0
    visits_per_year = 12 * 30.0 / avg_itv
    decay = math.exp(-recency / max(avg_itv * 2, 1))
    return round(visits_per_year * decay * avg_chk, 2)


def _ntile5(sorted_list: List, value) -> int:
    """
    NTILE(5) — делит отсортированный список на 5 равных групп.
    Возвращает 1-5. Чем выше value → тем выше квинтиль.
    """
    if not sorted_list or value is None:
        return 3
    n   = len(sorted_list)
    pos = sum(1 for x in sorted_list if x <= value)
    return max(1, min(5, (pos * 5 - 1) // n + 1))


def _sort_visits_for_flags(v_list: List[tuple]) -> List[tuple]:
    """Проведённые визиты клиента в порядке признаков первого и возвратного визита.

    Элемент — (visit_date, visit_datetime или "", altegio_record_id). Порядок полный
    и не зависит от порядка чтения: дата, затем время визита (момент в UTC; пустое
    время раньше любого в тот же день), затем номер записи по возрастанию."""
    return sorted(v_list, key=lambda x: (x[0], x[1] or "", x[2]))


def _rfm_segment(r: int, f: int, m: int) -> str:
    """Маппинг R/F/M квинтилей (1-5) в текстовый сегмент."""
    if r >= 4 and f >= 4 and m >= 4:
        return "Champions"
    if r >= 3 and f >= 3:
        return "Loyal"
    if r >= 4 and f <= 2:
        return "New"
    if r <= 2 and f >= 3 and m >= 3:
        return "Cant_Lose"
    if r <= 2 and f >= 2:
        return "At_Risk"
    if r == 1 and f == 1:
        return "Lost"
    return "Potential"

# =============================================================================
# ОСНОВНОЙ РАСЧЁТ
# =============================================================================

def calc_metrics(client: SupabaseClient, company_id: int) -> int:
    """
    Главная функция.
    Возвращает число строк метрик клиентов (b_client_metrics), записанных за этот прогон;
    0 — визитов нет либо запись метрик пропущена.
    """
    today = datetime.date.today()
    ph    = "metrics"

    # ── Загрузка данных ───────────────────────────────────────────────────────
    log_phase(1, "Загрузка b_visit")
    # pain_fixes Block 2.6, 4.3: снимок ошибок вокруг чтения визитов — снятие строк метрик клиентов
    # без визитов в счёте (_drop_stale_client_metrics) и «визитов нет» в b_client идут лишь
    # по полному чтению.
    visits_db_count = sb_count(client, ph, "b_visit", company_id, "altegio_record_id")
    errors_before_visits_read = _ERRORS
    visits_raw = sb_fetch_all(
        client, ph, "b_visit", company_id,
        "altegio_record_id,altegio_client_id,altegio_staff_id,"
        "visit_date,visit_datetime,total_sum,attendance,is_deleted,is_first_visit",
        order_by=["altegio_record_id"],   # UNIQUE (altegio_record_id, company_id)
    )
    # chain_send_fixes Block 5.1 (PJ7): повтор номера записи в прочитанных визитах — чтение
    # недостоверно (страница, пропустившая и повторившая строки), как у меток отмены Ами и клиентов
    # ниже. Обрыв чтения ловит снимок ошибок, повтор — этот счёт; оба держат visits_read_ok, и
    # разрушительные шаги (снятие строк метрик, «визитов нет», уборка ритма и сроков) пропускаются.
    visits_rids = [v.get("altegio_record_id") for v in visits_raw]
    visits_read_dupes = len(visits_rids) - len(set(visits_rids))
    visits_read_ok = (_ERRORS == errors_before_visits_read) and not visits_read_dupes
    if visits_read_dupes:
        err(ph, f"визиты: {visits_read_dupes} повторов номера записи, чтение недостоверно")
    # pain_fixes Block 4.3: сверка числом — только для разрушительного шага (full_read_ok ниже).
    visits_count_ok = visits_db_count is not None and len(visits_raw) >= visits_db_count
    if visits_db_count is not None and not visits_count_ok:
        warn(ph, f"визиты: прочитано {len(visits_raw)} из {visits_db_count} строк салона — "
                 f"чтение неполно")
    info(ph, f"Загружено визитов: {len(visits_raw)}")
    if not visits_raw:
        note(ph, "Нет визитов — метрики не рассчитываются")
        return 0

    # ── Метки «отменена через Ами» ───────────────────────────────────────────
    # pain_fixes Block 2.6 (N9A, ответ владельца 2.1): запись, отменённая через Ами, считается
    # как удалённая — выпадает и из неявок, и из «всего записей» (доля неявок клиента и её вес
    # в риске оттока, неявки мастера). Хозяин правила — knowledge/rules/neyavka.md;
    # в коде сервера оно записано в server/services/noshow-rule.ts. Здесь — его повтор на Python
    # (другой процесс и язык): «отменена через Ами» = attendance = -1 И у спутника визита
    # b_visit_ext той же пары (company_id, altegio_record_id) стоит ami_cancelled_at. Метка
    # читается только вместе с -1 (_is_gone ниже): ночная загрузка её не снимает. Пустая отметка
    # (None) за -1 не идёт — как COALESCE(attendance, 0) = -1 в noshow-rule.ts и патче 591.
    # Сбой чтения (обрыв или повтор номера записи — та же защита, что у признаков визита ниже):
    # sb_fetch_all пишет ошибку прогона, прогон салона кончается статусом failed, и метрики,
    # зависящие от меток, этой ночью НЕ пишутся (marks_read_ok) — остаются вчерашние.
    # Колонка заводится патчем 589: до него чтение падает каждую ночь — патч строго раньше кода.
    log_phase(1, "Загрузка меток отмены Ами (b_visit_ext)")
    errors_before_marks_read = _ERRORS
    ext_raw = sb_fetch_all(
        client, ph, "b_visit_ext", company_id,
        "altegio_record_id,ami_cancelled_at",
        order_by=["altegio_record_id"],   # UNIQUE (company_id, altegio_record_id)
    )
    ext_rids = [e.get("altegio_record_id") for e in ext_raw]
    marks_read_dupes = len(ext_rids) - len(set(ext_rids))
    marks_read_ok = (_ERRORS == errors_before_marks_read) and not marks_read_dupes
    if marks_read_dupes:
        err(ph, f"метки отмены Ами: {marks_read_dupes} повторов номера записи, чтение недостоверно")
    if not marks_read_ok:
        err(ph, "метки отмены Ами прочитаны не полностью — метрики клиентов, мастеров и пар "
                "услуг этой ночью не пишутся")
    ami_cancelled_rids = {e["altegio_record_id"] for e in ext_raw
                          if e.get("ami_cancelled_at") and e.get("altegio_record_id")}
    info(ph, f"Записей с меткой отмены Ами: {len(ami_cancelled_rids)}")

    def _is_ami_cancelled(v: dict) -> bool:
        """Отменена через Ами: -1 и метка спутника (не удалённая — у той своё основание)."""
        return (v.get("attendance") in ATTENDANCE_NOSHOW
                and v.get("altegio_record_id") in ami_cancelled_rids)

    def _is_gone(v: dict) -> bool:
        """Удалённая запись либо отменённая через Ами — в счёт не идёт."""
        return bool(v.get("is_deleted")) or _is_ami_cancelled(v)

    log_phase(2, "Загрузка b_visit_service")
    # pain_fixes Block 5.2: снимок ошибок и сверка числом вокруг чтения строк услуг — снятие
    # исчезнувших строк витрины входной услуги идёт лишь по полному чтению (svc_full_read_ok).
    svc_db_count = sb_count(client, ph, "b_visit_service", company_id, "visit_service_id")
    errors_before_svc_read = _ERRORS
    svc_raw = sb_fetch_all(
        client, ph, "b_visit_service", company_id,
        "altegio_record_id,altegio_service_id,service_title",
        order_by=["visit_service_id"],    # PRIMARY KEY; уникальной пары с company_id нет
    )
    svc_full_read_ok = (_ERRORS == errors_before_svc_read
                        and svc_db_count is not None and len(svc_raw) >= svc_db_count)
    info(ph, f"Загружено строк услуг: {len(svc_raw)}")

    # Индекс услуг по визиту (для метрик)
    svc_by_record: Dict[int, List[int]] = {}
    for s in svc_raw:
        rid, sid = s.get("altegio_record_id"), s.get("altegio_service_id")
        if rid and sid:
            svc_by_record.setdefault(rid, []).append(sid)

    log_phase(2, "Загрузка b_client")
    # pain_fixes Block 4.3 (X22, ответы владельца 41 и 12): сводные поля клиента читаются, чтобы
    # клиенту без визитов в счёте ставить «визитов нет» только там, где оно ещё не стоит; число
    # визитов Altegio — из сырья клиента (raw_data.visits, при его отсутствии raw_data.visits_count —
    # те же поля, что прежде раскладывала синхронизация), это ETL-раскладка сырья в колонку
    # total_visits. Защита полноты — как у визитов и меток: обрыв чтения или повтор номера
    # клиента — «визитов нет» этой ночью не ставится и строки метрик не снимаются.
    clients_db_count = sb_count(client, ph, "b_client", company_id, "altegio_client_id")
    errors_before_clients_read = _ERRORS
    clients_raw = sb_fetch_all(
        client, ph, "b_client", company_id,
        "altegio_client_id,name,birth_date,gender,phone,phone_normalized,email,is_deleted,"
        "first_visit_date,last_visit_date,total_visits,total_spent,churn_risk,rfm_segment,"
        "altegio_visits:raw_data->visits,altegio_visits_count:raw_data->visits_count",
        order_by=["altegio_client_id"],   # UNIQUE (altegio_client_id, company_id)
    )
    clients_rids = [c.get("altegio_client_id") for c in clients_raw]
    clients_read_dupes = len(clients_rids) - len(set(clients_rids))
    clients_read_ok = (_ERRORS == errors_before_clients_read) and not clients_read_dupes
    if clients_read_dupes:
        err(ph, f"клиенты: {clients_read_dupes} повторов номера клиента, чтение недостоверно")
    clients_count_ok = clients_db_count is not None and len(clients_raw) >= clients_db_count
    if clients_db_count is not None and not clients_count_ok:
        warn(ph, f"клиенты: прочитано {len(clients_raw)} из {clients_db_count} строк салона — "
                 f"чтение неполно")
    info(ph, f"Загружено клиентов: {len(clients_raw)}")

    log_phase(2, "Загрузка b_employee")
    employees_raw = sb_fetch_all(
        client, ph, "b_employee", company_id,
        "altegio_staff_id,name,specialization,is_active",
        order_by=["altegio_staff_id"],    # UNIQUE (altegio_staff_id, company_id)
    )
    info(ph, f"Загружено сотрудников: {len(employees_raw)}")

    log_phase(2, "Загрузка b_transaction")
    tx_raw = sb_fetch_all(
        client, ph, "b_transaction", company_id,
        "altegio_client_id,amount,expense_id,is_deleted",
        order_by=["altegio_tx_id"],       # uq_b_transaction UNIQUE (altegio_tx_id, company_id)
    )
    info(ph, f"Загружено транзакций: {len(tx_raw)}")

    # Доходные expense_id (aligned with Altegio revenue categories)
    REVENUE_EXPENSE_IDS = {5, 6, 7, 8, 10, 12}
    tx_by_client: Dict[int, float] = {}
    for tx in tx_raw:
        if tx.get("is_deleted"):
            continue
        eid = tx.get("expense_id")
        if eid not in REVENUE_EXPENSE_IDS:
            continue
        cid = tx.get("altegio_client_id")
        if not cid:
            continue
        tx_by_client[cid] = tx_by_client.get(cid, 0) + float(tx.get("amount") or 0)
    info(ph, f"Клиентов с доходными транзакциями: {len(tx_by_client)}")

    # ── Группировка визитов по клиентам ───────────────────────────────────────
    log_phase(3, "Агрегация по клиентам")
    by_client: Dict[int, List[dict]] = {}
    skipped = 0
    for v in visits_raw:
        # pain_fixes Block 2.6: отменённая через Ами — как удалённая (_is_gone выше).
        if _is_gone(v):
            continue
        cid = v.get("altegio_client_id")
        if not cid:
            skipped += 1
            continue
        by_client.setdefault(cid, []).append(v)

    info(ph, f"Клиентов с визитами: {len(by_client)}  (пропущено без client_id: {skipped})")

    # ── Загрузка настроек риска оттока из b_company_settings ─────────────────
    # Читаем один раз на компанию, используем в цикле расчёта порогов риска.
    #
    # ВНИМАНИЕ: churn.exclude_after_days («активная база») здесь НЕ читается намеренно.
    # Это не факт о клиенте, а способ на него смотреть, и салон меняет его в настройках
    # в любой момент. Отсечка применяется ТОЛЬКО на чтении, на сервере:
    #   server/lib/company-settings.ts  → getExcludeAfterDays()  (единственная точка чтения)
    #   server/services/salon-health.ts → сводка здоровья базы на чтении
    # Пока отсечка жила и здесь тоже, у настройки было два читателя, и они расходились:
    # счётчики на экране здоровья базы приходили отсюда (вчерашние), а список под ними
    # сервер строил живьём; салон двигал настройку днём — цифры сходились только к утру.
    # ПРАВИЛО-БЛИЗНЕЦ: если отсечка снова понадобится в ночном расчёте — это возврат к
    # двум читателям одной настройки и к молчаливому разъезду цифр между экраном и БД.
    min_visits_for_analysis = 2
    try:
        resp = (client.table("b_company_settings")
                .select("settings")
                .eq("company_id", company_id)
                .maybe_single()
                .execute())
        if resp.data and resp.data.get("settings"):
            churn_cfg = resp.data["settings"].get("churn", {}) or {}
            min_visits_for_analysis = int(churn_cfg.get("min_visits_for_analysis", 2))
        info(ph, f"churn settings: min_visits={min_visits_for_analysis}")
    except Exception as e:
        warn(ph, f"b_company_settings load failed, using defaults: {e}")

    # ── Расчёт по каждому клиенту ─────────────────────────────────────────────
    log_phase(4, "Расчёт метрик")

    # Буферы для RFM квинтилей — нужны все значения чтобы посчитать NTILE
    all_recency:     List[int]   = []
    all_visits_done: List[int]   = []
    all_spent:       List[float] = []

    # Промежуточный результат по клиенту
    client_stats: Dict[int, dict] = {}

    # Серия salons20_fixes, блок 3.3 (ответ владельца 191 — тем же правилом, что Пульс):
    # знаменатель доли неявок клиента — НАСТУПИВШИЕ записи, то есть всякая запись в счёте
    # (удалённые и отменённые через Ами отсеяны раньше, _is_gone), которая не будущая.
    # «Будущая запись» — правило дома clientFutureVisitSql (server/services/booking-read.ts):
    # отметка 0 или 2, момент visit_datetime есть и не раньше текущего момента. Здесь — его
    # повтор на Python (другой процесс и язык); SQL-повтор того же условия — patch_594
    # (CTE visits_all, счёт matured_visits). Правится вместе с обоими. Момент визита
    # разбирается из строки ответа (_parse_event_at); пустой или неразборчивый момент и пустая
    # отметка — запись не будущая, как в правиле дома. Неявка (-1) будущей не бывает, поэтому
    # числитель всегда внутри знаменателя. Текущий момент берётся один раз на прогон салона.
    now_utc = datetime.datetime.now(datetime.timezone.utc)

    def _is_future_visit(v: dict) -> bool:
        if v.get("attendance") not in (0, 2):
            return False
        moment = _parse_event_at(v.get("visit_datetime"))
        return moment is not None and moment >= now_utc

    for cid, visits in by_client.items():
        # Хронологическая сортировка
        visits_sorted = sorted(
            visits,
            key=lambda v: v.get("visit_date") or "0000-00-00"
        )

        completed = [v for v in visits_sorted
                     if v.get("attendance") in ATTENDANCE_COMPLETED
                     and v.get("visit_date")]
        noshows   = [v for v in visits_sorted
                     if v.get("attendance") in ATTENDANCE_NOSHOW]

        # Даты первого/последнего визита — ТОЛЬКО по фактическому приходу.
        # Раньше считались по всем записям подряд, включая будущие и неявки: клиент
        # с записью на следующей неделе получал last_visit_date в будущем и
        # отрицательную давность (на PROD таких было 62). Решение 7.1 серии
        # visit_completed_unification.
        dates     = [v["visit_date"] for v in completed]
        first_dt  = dates[0]  if dates else None
        last_dt   = dates[-1] if dates else None

        try:
            recency = (today - datetime.date.fromisoformat(last_dt)).days if last_dt else 9999
        except ValueError:
            recency = 9999

        visits_total = len(visits_sorted)
        visits_done  = len(completed)
        noshow_cnt   = len(noshows)
        # Знаменатель — наступившие записи (_is_future_visit выше); ни одной — доля 0.
        matured_cnt  = sum(1 for v in visits_sorted if not _is_future_visit(v))
        noshow_pct   = round(noshow_cnt / max(matured_cnt, 1) * 100, 1)

        # Финансы: spent/ltv_actual из транзакций, avg_check по визитам
        spent    = round(tx_by_client.get(cid, 0), 2)
        amounts  = [float(v.get("total_sum") or 0) for v in completed]
        avg_chk  = round(sum(amounts) / len(amounts), 2) if amounts else 0.0
        last_chk = amounts[-1] if amounts else 0.0

        # Интервалы между датами завершённых визитов (уникальные даты)
        c_dates = sorted(set(v["visit_date"] for v in completed if v.get("visit_date")))
        gaps: List[int] = []
        for i in range(1, len(c_dates)):
            try:
                d1 = datetime.date.fromisoformat(c_dates[i-1])
                d2 = datetime.date.fromisoformat(c_dates[i])
                g  = (d2 - d1).days
                if g > 0:
                    gaps.append(g)
            except ValueError:
                pass

        avg_itv    = round(sum(gaps) / len(gaps), 1) if gaps else None
        median_itv = round(_stats.median(gaps), 1)   if len(gaps) >= 2 else avg_itv
        last_itv   = gaps[-1]                         if gaps else None
        itv_trend  = _interval_trend(gaps)
        ck_trend   = _check_trend(amounts)

        # effective_interval = GREATEST(avg_interval, last_gap). Теперь он нужен только
        # признаку возвратного визита (cs.get("effective_itv") ниже); риск, балл,
        # ожидаемый визит и просрочка считаются от среднего промежутка (ARCH-075 FR-26).
        effective_itv = max(avg_itv or 0, last_itv or 0) or avg_itv

        # Топ-услуга
        all_sids: List[int] = []
        for v in completed:
            rid = v.get("altegio_record_id")
            if rid:
                all_sids.extend(svc_by_record.get(rid, []))
        top_svc_id = max(set(all_sids), key=all_sids.count) if all_sids else None

        # Разнообразие услуг
        svc_variety = len(set(all_sids))

        # Топ-мастер
        staff_counts: Dict[int, int] = {}
        for v in completed:
            sid = v.get("altegio_staff_id")
            if sid:
                staff_counts[sid] = staff_counts.get(sid, 0) + 1
        top_staff_id = max(staff_counts, key=staff_counts.get) if staff_counts else None

        # ── Персональные пороги риска оттока ─────────────────────────────
        # Личный цикл риска — средний промежуток между визитами (avg_itv, ARCH-075 FR-26);
        # используется только если у клиента достаточно визитов
        # (visits_done >= min_visits_for_analysis). Иначе работают одни нижние пределы
        # ступеней из общего файла правила. Нижний предел не даёт клиенту с очень
        # коротким циклом попасть в риск слишком рано.
        has_personal_cycle = (
            visits_done >= min_visits_for_analysis
            and avg_itv is not None
            and avg_itv > 0
        )
        base_itv = float(avg_itv) if has_personal_cycle else 0.0

        _rule_medium  = CHURN_RISK_RULE["medium"]
        _rule_high    = CHURN_RISK_RULE["high"]
        _rule_churned = CHURN_RISK_RULE["churned"]
        threshold_medium  = max(base_itv * _rule_medium["multiplier"],  _rule_medium["min_days"])
        threshold_high    = max(base_itv * _rule_high["multiplier"],    _rule_high["min_days"])
        threshold_churned = max(base_itv * _rule_churned["multiplier"], _rule_churned["min_days"])

        # Churn score (0-100) = recency_factor + trend_factor + noshow_factor
        if recency > threshold_churned:
            r_component = 50.0
        elif recency > threshold_high:
            r_component = 35.0
        elif recency > threshold_medium:
            r_component = 20.0
        else:
            r_component = 5.0

        # Тренд интервалов: клиент стал ходить реже → штраф
        if itv_trend == "growing":      # интервалы растут — реже ходит
            t_component = 25.0
        elif itv_trend == "single":     # один визит — неопределённость
            t_component = 15.0
        elif itv_trend == "stable":     # стабильно
            t_component = 10.0
        else:                            # "shrinking" — стал чаще ходить
            t_component = 0.0

        if noshow_pct > 40:
            n_component = 20.0
        elif noshow_pct > 20:
            n_component = 10.0
        else:
            n_component = 0.0

        churn_score = round(r_component + t_component + n_component, 1)

        # Churn risk — по тем же персональным порогам
        if recency > threshold_churned:
            c_risk = "churned"
        elif recency > threshold_high:
            c_risk = "high"
        elif recency > threshold_medium:
            c_risk = "medium"
        else:
            c_risk = "low"

        # «Данных нет» ≠ «ушёл». У клиента без единого фактического прихода даты визита
        # не существует, recency = 9999 и риск механически выпал бы в "churned" — салон
        # получил бы сотню людей на обзвон, про которых система ничего не знает.
        # Риск и балл оставляем пустыми: экраны рисуют неизвестный риск серым, в список
        # обзвона и в письмо возврата (там нужен high/medium) такой клиент не попадает.
        # Свежесть при этом НАМЕРЕННО остаётся 9999 («очень давно»), а не пустой: пустая
        # проходит фильтры «не старше N дней» как годная и тихо открыла бы поводы,
        # которые сегодня до клиента не доходят. Решения владельца 9.1, 1.1 и 2.2.
        # Оговорка: заглушка 9999 живёт только в метриках. Зеркало даты визита в карточке
        # клиента при этом становится пустым, и фильтры аудитории рассылки читают именно
        # его — там клиента отсекает пустая дата (не проходит ни «позже», ни «раньше»),
        # то есть другим механизмом. Не путать при правке фильтров.
        if not completed:
            c_risk = None
            churn_score = None

        # Expected next visit
        exp_next    = None
        days_overdue = 0
        if last_dt and avg_itv:
            try:
                last_d = datetime.date.fromisoformat(last_dt)
                exp_next = last_d + datetime.timedelta(days=int(avg_itv))
                if exp_next < today:
                    days_overdue = (today - exp_next).days
                    exp_next = None
            except ValueError:
                pass

        # LTV predicted
        ltv_pred = _ltv_predicted(recency, avg_itv, avg_chk)

        client_stats[cid] = dict(
            first_dt=first_dt, last_dt=last_dt,
            recency=recency, visits_total=visits_total,
            visits_done=visits_done, noshow_cnt=noshow_cnt,
            noshow_pct=noshow_pct, avg_itv=avg_itv,
            median_itv=median_itv, last_itv=last_itv,
            itv_trend=itv_trend, effective_itv=effective_itv,
            spent=spent, avg_chk=avg_chk, last_chk=last_chk,
            ck_trend=ck_trend, top_svc_id=top_svc_id,
            top_staff_id=top_staff_id, svc_variety=svc_variety,
            c_risk=c_risk, c_score=churn_score,
            exp_next=exp_next.isoformat() if exp_next else None,
            days_overdue=days_overdue, ltv_pred=ltv_pred,
            has_appearance=bool(completed),
        )

        # Клиент без единого прихода в группировку по давности-частоте-деньгам не входит
        # (решение владельца 2.1, симметрия с пустым риском). Иначе его заглушка давности
        # 9999 садится в самую давнюю корзину и СДВИГАЕТ границы квинтилей для всей базы —
        # группа менялась бы и у клиентов, которых правка не касается, а по группам идут
        # рассылки. Такие клиенты остаются с пустой группой.
        if completed:
            all_recency.append(recency)
            all_visits_done.append(visits_done)
            all_spent.append(spent)

    info(ph, f"Статистика рассчитана для {len(client_stats)} клиентов")

    # ── RFM квинтили ──────────────────────────────────────────────────────────
    log_phase(5, "RFM квинтили")
    sorted_rec  = sorted(all_recency)
    sorted_freq = sorted(all_visits_done)
    sorted_mon  = sorted(all_spent)
    info(ph, f"Recency   min={min(all_recency) if all_recency else 0}  "
             f"max={max(all_recency) if all_recency else 0}  "
             f"median={_stats.median(all_recency) if all_recency else 0:.0f}")
    info(ph, f"Frequency min={min(all_visits_done) if all_visits_done else 0}  "
             f"max={max(all_visits_done) if all_visits_done else 0}")
    info(ph, f"Monetary  min={min(all_spent) if all_spent else 0:.0f}  "
             f"max={max(all_spent) if all_spent else 0:.0f}")

    # ── Сборка строк b_client_metrics ────────────────────────────────────────
    log_phase(6, "Формирование строк b_client_metrics")
    metric_rows: List[dict] = []
    rfm_dist:    Dict[str, int] = {}
    risk_dist:   Dict[Optional[str], int] = {}   # ключ None — корзина «данных нет»

    for cid, cs in client_stats.items():
        if cs["has_appearance"]:
            r_score = 6 - _ntile5(sorted_rec,  cs["recency"])  # инверсия: меньше recency = лучше
            f_score = _ntile5(sorted_freq, cs["visits_done"])
            m_score = _ntile5(sorted_mon,  cs["spent"])
            rfm_seg = _rfm_segment(r_score, f_score, m_score)
        else:
            # «Данных нет» — ни риска, ни группы: приходов не было, судить не о чем.
            r_score = f_score = m_score = None
            rfm_seg = None

        rfm_dist[rfm_seg or "нет данных"] = rfm_dist.get(rfm_seg or "нет данных", 0) + 1
        risk_dist[cs["c_risk"]] = risk_dist.get(cs["c_risk"], 0) + 1

        metric_rows.append({
            "altegio_client_id":    cid,
            "company_id":           company_id,
            "calculated_at":        now_iso(),
            "first_visit_date":     cs["first_dt"],
            "last_visit_date":      cs["last_dt"],
            "recency_days":         cs["recency"],
            "total_visits":         cs["visits_total"],
            "completed_visits":     cs["visits_done"],
            "noshow_count":         cs["noshow_cnt"],
            "noshow_rate":          cs["noshow_pct"],
            "avg_interval_days":    cs["avg_itv"],
            "median_interval_days": cs["median_itv"],
            "last_interval_days":   cs["last_itv"],
            "interval_trend":       cs["itv_trend"],
            "total_spent":          cs["spent"],
            "avg_check":            cs["avg_chk"],
            "last_check":           cs["last_chk"],
            "check_trend":          cs["ck_trend"],
            "top_service_id":       cs["top_svc_id"],
            "top_staff_id":         cs["top_staff_id"],
            "service_variety":      cs["svc_variety"],
            "rfm_r":                r_score,
            "rfm_f":                f_score,
            "rfm_m":                m_score,
            "rfm_segment":          rfm_seg,
            "churn_risk":           cs["c_risk"],
            "churn_score":          cs["c_score"],
            "expected_next_visit":  cs["exp_next"],
            "days_overdue":         cs["days_overdue"],
            "ltv_actual":           cs["spent"],
            "ltv_predicted_12m":    cs["ltv_pred"],
        })

    # ── Запись b_client_metrics ───────────────────────────────────────────────
    log_phase(7, f"Запись b_client_metrics  ({len(metric_rows)} строк)")

    def on_metrics_batch(batch_n, total_so_far):
        sync_log_update_progress(client, _SYNC_LOG_ID, "metrics", total_so_far, len(metric_rows))

    # pain_fixes Block 2.6: строки метрик зависят от меток отмены Ами (total_visits, неявки,
    # вес неявок в churn_score) — при неполном чтении меток не пишутся (marks_read_ok выше).
    n_metrics = 0
    if marks_read_ok:
        n_metrics = sb_upsert_batch(
            client, ph, "b_client_metrics", metric_rows,
            on_conflict="altegio_client_id,company_id",
            on_batch_done=on_metrics_batch
        )
        ok(ph, f"b_client_metrics: записано {n_metrics}")
    else:
        warn(ph, "b_client_metrics: запись пропущена — метки отмены Ами прочитаны не полностью")

    # pain_fixes Block 4.3 (X22, ответ владельца 41): строка метрик клиента, которому этой ночью
    # строка не пишется (нет ни одной записи в счёте — все удалены, отменены через Ами или их нет
    # вовсе), снимается. Обобщает снятие блока 2.6 (клиенты только с отменами Ами) — путь снятия
    # один. Только при полном чтении визитов, меток и клиентов.
    counted_cids = {r["altegio_client_id"] for r in metric_rows}
    full_read_ok = (visits_read_ok and marks_read_ok and clients_read_ok
                    and visits_count_ok and clients_count_ok)
    if full_read_ok:
        _drop_stale_client_metrics(client, ph, company_id, counted_cids)
    else:
        warn(ph, "b_client_metrics: снятие строк клиентов без визитов в счёте пропущено — "
                 "визиты, метки отмены Ами или клиенты прочитаны не полностью")

    # ── Обновление b_client ───────────────────────────────────────────────────
    log_phase(8, "Обновление сводных полей b_client")
    client_updates = []
    for row in metric_rows:
        client_updates.append({
            "altegio_client_id": row["altegio_client_id"],
            "company_id":        company_id,
            "first_visit_date":  row["first_visit_date"],
            "last_visit_date":   row["last_visit_date"],
            "total_visits":      row["total_visits"],
            "total_spent":       row["total_spent"],
            "churn_risk":        row["churn_risk"],
            "rfm_segment":       row["rfm_segment"],
            "updated_at":        now_iso(),
        })

    # total_visits и churn_risk зависят от меток — та же защита.
    n_clients = 0
    if marks_read_ok:
        n_clients = sb_upsert_batch(
            client, ph, "b_client", client_updates,
            on_conflict="altegio_client_id,company_id"
        )
        ok(ph, f"b_client: обновлено {n_clients}")
    else:
        warn(ph, "b_client: обновление сводных полей пропущено — метки отмены Ами прочитаны не полностью")

    # pain_fixes Block 4.3 (X22, ответы владельца 41 и 12): неудалённому клиенту салона, которому
    # этой ночью строка метрик не пишется, сводные поля — «визитов нет»: даты пустые, потрачено 0,
    # риск 'unknown' (умолчание таблицы), группа пустая. Число визитов — 0, если у клиента в нашей
    # истории есть хоть одна запись (любая, с удалёнными и отменёнными через Ами); если наша
    # история его не видит вовсе (ни одной строки b_visit — клиент старше нашей истории), остаётся
    # число Altegio из сырья клиента, нет его — 0. Пишутся только клиенты, у которых хоть одно
    # поле отличается от прочитанного. Только при полном чтении визитов, меток и клиентов.
    if full_read_ok:
        seen_in_history = {v.get("altegio_client_id") for v in visits_raw
                           if v.get("altegio_client_id")}
        no_visit_updates = []
        for c in clients_raw:
            cid = c.get("altegio_client_id")
            if not cid or c.get("is_deleted") or cid in counted_cids:
                continue
            target_visits = 0 if cid in seen_in_history else _altegio_visits_from_raw(c)
            unchanged = (c.get("first_visit_date") is None
                         and c.get("last_visit_date") is None
                         and float(c.get("total_spent") or 0) == 0
                         and c.get("churn_risk") == "unknown"
                         and c.get("rfm_segment") is None
                         and c.get("total_visits") == target_visits)
            if unchanged:
                continue
            no_visit_updates.append({
                "altegio_client_id": cid,
                "company_id":        company_id,
                "first_visit_date":  None,
                "last_visit_date":   None,
                "total_visits":      target_visits,
                "total_spent":       0,
                "churn_risk":        "unknown",
                "rfm_segment":       None,
                "updated_at":        now_iso(),
            })
        info(ph, f"b_client: клиентов без визитов в счёте с устаревшими сводными полями — "
                 f"{len(no_visit_updates)}")
        if no_visit_updates:
            n_no_visit = sb_upsert_batch(
                client, ph, "b_client", no_visit_updates,
                on_conflict="altegio_client_id,company_id"
            )
            ok(ph, f"b_client: «визитов нет» поставлено {n_no_visit}")
    else:
        warn(ph, "b_client: «визитов нет» клиентам без визитов в счёте не ставится — "
                 "визиты, метки отмены Ами или клиенты прочитаны не полностью")

    # ── Цикл посещений по услугам (ARCH-017 п.2.2) ───────────────────────────
    log_phase(8, "Расчёт b_client_service_cycle + b_service_ext")
    # service_rhythm Block 2.1 (ARCH-075 FR-2): уборка выпавших строк ритма — только при полном
    # чтении визитов, строк услуг визитов и меток отмены Ами.
    calc_service_cycles(client, company_id, by_client, svc_by_record,
                        delete_stale=(visits_read_ok and visits_count_ok
                                      and svc_full_read_ok and marks_read_ok))

    # ── Проставляем is_first_visit и is_return_visit в b_visit ────────────────
    log_phase(8, "Проставляем is_first_visit / is_return_visit → b_visit")
    info(ph, "Собираем первые визиты каждого клиента для batch-update…")

    # Признаки ставятся В ОБЕ СТОРОНЫ (ARCH-048 FR-46, слово владельца 2026-09-17;
    # блок 2.3 серии webhook_kinds): этот расчёт — их единственный писатель, выгрузка
    # их больше не пишет. true — визитам набора, false — визитам салона, у которых
    # признак стоит, а в наборе их нет. Круг один и тот же для обеих сторон: все
    # визиты этого салона, прочитанные здесь. Чтение оборвалось — набор неполон,
    # и снимать признаки по нему нельзя: сторона false в этом прогоне пропускается.
    errors_before_flags_read = _ERRORS
    all_visits_for_flags = sb_fetch_all(
        client, ph, "b_visit", company_id,
        "altegio_record_id,altegio_client_id,visit_date,visit_datetime,attendance,"
        "is_first_visit,is_return_visit,is_deleted",
        order_by=["altegio_record_id"],   # UNIQUE (altegio_record_id, company_id)
    )
    flags_read_complete = (_ERRORS == errors_before_flags_read)
    # pain_fixes Block 5.2: сверка числом повторного чтения — только для снятия строк витрины
    # входной услуги (набор первых визитов строится отсюда); снятие признаков её не берёт.
    flags_count_ok = visits_db_count is not None and len(all_visits_for_flags) >= visits_db_count
    # Страховка (круг 2 блока 2.3): повтор номера записи в прочитанном — чтение
    # недостоверно, набор может быть неполон; снятие признаков пропускается.
    flags_rids = [v.get("altegio_record_id") for v in all_visits_for_flags]
    flags_read_dupes = len(flags_rids) - len(set(flags_rids))

    # Удалённая запись в набор первого и возвратного визита не входит (долг 4M3), поэтому
    # признак достаётся настоящей ранней записи. Чтение выше намеренно не сужено: сторона
    # false ниже идёт по тем же строкам вместе с удалёнными, и удалённая запись признак теряет.
    by_client_visits: Dict[int, List[tuple]] = {}
    for v in all_visits_for_flags:
        if v.get("is_deleted"):
            continue
        cid = v.get("altegio_client_id")
        rid = v.get("altegio_record_id")
        vdt = v.get("visit_date")
        att = v.get("attendance", 0)
        if cid and rid and vdt and att in ATTENDANCE_COMPLETED:
            by_client_visits.setdefault(cid, []).append(
                (vdt, v.get("visit_datetime") or "", rid))

    first_visit_rids:  set = set()
    return_visit_rids: set = set()

    for cid, v_list in by_client_visits.items():
        # Порядок детерминированный (круг починки 1 блока 2.3): дата, затем время
        # визита, затем номер записи по возрастанию. Прежде сортировка шла по одной
        # дате, и при двух визитах клиента в один день первый зависел от порядка
        # чтения — теперь, когда проигравший теряет признак (сторона false), первый
        # визит переезжал бы между ними каждую ночь. Правило прежнее: первый —
        # самый ранний проведённый визит. Тот же порядок держит и возвратный визит.
        sorted_visits = _sort_visits_for_flags(v_list)
        if sorted_visits:
            first_visit_rids.add(sorted_visits[0][2])

        cs = client_stats.get(cid, {})
        ai = cs.get("effective_itv")
        if ai and len(sorted_visits) >= 2:
            for i in range(1, len(sorted_visits)):
                try:
                    d1 = datetime.date.fromisoformat(sorted_visits[i-1][0])
                    d2 = datetime.date.fromisoformat(sorted_visits[i][0])
                    gap = (d2 - d1).days
                    if gap > ai * 2:
                        return_visit_rids.add(sorted_visits[i][2])
                except ValueError:
                    pass

    info(ph, f"is_first_visit  → {len(first_visit_rids)} записей")
    info(ph, f"is_return_visit → {len(return_visit_rids)} записей")

    # Сторона false: визиты того же круга (этот салон, то же чтение), у которых
    # признак стоит, а в наборе их нет.
    clear_first_rids:  set = set()
    clear_return_rids: set = set()
    if flags_read_complete and not flags_read_dupes:
        for v in all_visits_for_flags:
            rid = v.get("altegio_record_id")
            if not rid:
                continue
            if v.get("is_first_visit") and rid not in first_visit_rids:
                clear_first_rids.add(rid)
            if v.get("is_return_visit") and rid not in return_visit_rids:
                clear_return_rids.add(rid)
        info(ph, f"is_first_visit  снять → {len(clear_first_rids)} записей")
        info(ph, f"is_return_visit снять → {len(clear_return_rids)} записей")
    elif not flags_read_complete:
        warn(ph, "признаки визитов: снятие устаревших пропущено — чтение визитов "
                 "салона оборвалось, набор неполон")
    else:
        warn(ph, f"признаки визитов: снятие устаревших пропущено — в прочитанном "
                 f"{flags_read_dupes} повторов номера записи, чтение недостоверно")

    if DRY_RUN:
        dry_log(ph, f"SKIP UPDATE b_visit is_first_visit ({len(first_visit_rids)} rows)")
        dry_log(ph, f"SKIP UPDATE b_visit is_return_visit ({len(return_visit_rids)} rows)")
        dry_log(ph, f"SKIP UPDATE b_visit is_first_visit=false ({len(clear_first_rids)} rows)")
        dry_log(ph, f"SKIP UPDATE b_visit is_return_visit=false ({len(clear_return_rids)} rows)")
    else:
        BATCH = 200
        n_first = 0
        first_list = list(first_visit_rids)
        for i in range(0, len(first_list), BATCH):
            batch = first_list[i:i+BATCH]
            t0 = time.monotonic()
            try:
                resp = (client.table("b_visit")
                        .update({"is_first_visit": True})
                        .in_("altegio_record_id", batch)
                        .eq("company_id", company_id)
                        .execute())
                ms = (time.monotonic() - t0) * 1000
                n_first += len(resp.data) if resp.data else len(batch)
                sb_log(ph, "b_visit", f"UPD is_first_visit b{i//BATCH+1}", len(batch), ms)
            except Exception as e:
                err(ph, f"is_first_visit update error: {e}")

        n_return = 0
        return_list = list(return_visit_rids)
        for i in range(0, len(return_list), BATCH):
            batch = return_list[i:i+BATCH]
            t0 = time.monotonic()
            try:
                resp = (client.table("b_visit")
                        .update({"is_return_visit": True})
                        .in_("altegio_record_id", batch)
                        .eq("company_id", company_id)
                        .execute())
                ms = (time.monotonic() - t0) * 1000
                n_return += len(resp.data) if resp.data else len(batch)
                sb_log(ph, "b_visit", f"UPD is_return_visit b{i//BATCH+1}", len(batch), ms)
            except Exception as e:
                err(ph, f"is_return_visit update error: {e}")

        n_first_off = 0
        clear_first_list = list(clear_first_rids)
        for i in range(0, len(clear_first_list), BATCH):
            batch = clear_first_list[i:i+BATCH]
            t0 = time.monotonic()
            try:
                resp = (client.table("b_visit")
                        .update({"is_first_visit": False})
                        .in_("altegio_record_id", batch)
                        .eq("company_id", company_id)
                        .execute())
                ms = (time.monotonic() - t0) * 1000
                n_first_off += len(resp.data) if resp.data else len(batch)
                sb_log(ph, "b_visit", f"UPD is_first_visit=false b{i//BATCH+1}", len(batch), ms)
            except Exception as e:
                err(ph, f"is_first_visit=false update error: {e}")

        n_return_off = 0
        clear_return_list = list(clear_return_rids)
        for i in range(0, len(clear_return_list), BATCH):
            batch = clear_return_list[i:i+BATCH]
            t0 = time.monotonic()
            try:
                resp = (client.table("b_visit")
                        .update({"is_return_visit": False})
                        .in_("altegio_record_id", batch)
                        .eq("company_id", company_id)
                        .execute())
                ms = (time.monotonic() - t0) * 1000
                n_return_off += len(resp.data) if resp.data else len(batch)
                sb_log(ph, "b_visit", f"UPD is_return_visit=false b{i//BATCH+1}", len(batch), ms)
            except Exception as e:
                err(ph, f"is_return_visit=false update error: {e}")

        ok(ph, f"b_visit: is_first_visit={n_first}  is_return_visit={n_return}  "
               f"снято: is_first_visit={n_first_off}  is_return_visit={n_return_off}")

    # ── Сводка по сегментам ───────────────────────────────────────────────────
    log_phase(9, "Сводка по сегментам")
    section("Распределение churn_risk")
    # None — корзина «данных нет» (ни одного фактического прихода): её видно в логе
    # прогона, иначе оператор не заметит, если число поедет от ночи к ночи.
    for k in ("low", "medium", "high", "churned", None):
        v = risk_dist.get(k, 0)
        k = k or "нет данных"
        bar = "█" * min(40, v // max(1, len(client_stats) // 40))
        info(ph, f"  {k:<10} {v:>5}  {bar}")

    section("Распределение rfm_segment")
    for k, v in sorted(rfm_dist.items(), key=lambda x: -x[1]):
        info(ph, f"  {k:<15} {v:>5}")

    # ── Агрегаты b_agg_* ─────────────────────────────────────────────────────
    # min_visits_for_analysis уже прочитан выше, перед циклом расчёта
    # (см. блок "Загрузка настроек риска оттока").
    sync_log_update_progress(client, _SYNC_LOG_ID, "aggregates", n_metrics, len(metric_rows))
    log_phase(10, "Расчёт агрегатов b_agg_*")
    # pain_fixes Block 2.6: сводка салона и сегменты берут риск оттока клиентов (вес неявок),
    # пары услуг и мастера — набор живых записей; при неполном чтении меток не пишутся.
    if marks_read_ok:
        calc_agg_salon_summary(client, company_id, clients_raw, metric_rows)
        calc_agg_rfm_segments(client, company_id, metric_rows)
    else:
        warn(ph, "b_agg_salon_summary, b_agg_rfm_segments, b_agg_crosssell, b_agg_entry_ltv, "
                 "b_agg_staff_summary: "
                 "запись пропущена — метки отмены Ами прочитаны не полностью")
    # Пары услуг и показатели мастеров считаются только по живым записям (долг 4M3). Набор
    # удалённых номеров один на обе витрины. Строка услуги связана с записью парой
    # altegio_record_id + company_id: оба чтения выше уже сужены этим салоном. Отсеиваются
    # только удалённые: неявки и будущие записи остаются. pain_fixes Block 2.6: отменённая через
    # Ами запись считается удалённой и здесь (_is_gone выше) — ни в неявках мастера, ни в парах.
    deleted_rids = {v["altegio_record_id"] for v in visits_raw
                    if _is_gone(v) and v.get("altegio_record_id")}
    live_visits = [v for v in visits_raw if not _is_gone(v)]
    live_svc = [s for s in svc_raw if s.get("altegio_record_id") not in deleted_rids]
    if marks_read_ok:
        calc_agg_crosssell(client, company_id, live_svc)
    # Витрина входной услуги строится по признаку первого визита ЭТОЙ ночи — набору
    # фазы 8, а не по is_first_visit из чтения фазы 1 (оно сделано до пересчёта).
    # Набор недостоверен — тем же условием, что пропускает снятие признаков, — витрина
    # берёт признак из прочитанных визитов, как до блока 2.3а.
    entry_first_rids = (first_visit_rids
                        if flags_read_complete and not flags_read_dupes else None)
    if entry_first_rids is None:
        warn(ph, "витрина входной услуги: набор первых визитов этой ночи недостоверен — "
                 "строится по признаку, прочитанному до пересчёта")
    # pain_fixes Block 2.6: витрина входной услуги берёт LTV из строк метрик — та же защита меток.
    if marks_read_ok:
        # pain_fixes Block 5.2: исчезнувшие строки витрины снимаются только при полном чтении визитов,
        # строк услуг и набора первых визитов этой ночи — иначе урезанный расчёт стёр бы настоящие.
        calc_agg_entry_ltv(client, company_id, visits_raw, svc_raw, metric_rows,
                           first_visit_rids=entry_first_rids,
                           delete_stale=(visits_read_ok and visits_count_ok and svc_full_read_ok
                                         and entry_first_rids is not None and flags_count_ok))
    if marks_read_ok:
        calc_agg_staff_summary(client, company_id, live_visits, employees_raw, live_svc)
        # chain_send_fixes Block 5.1 (PJ7, ok-log-after-skip): строка «записаны» — только когда агрегаты
        # правда писались; при пропуске по меткам warn о пропуске стоит выше, второй строки не нужно.
        ok(ph, "Агрегаты записаны в b_agg_*")

    # Общие снимки (b_mv_churn_risk, b_mv_visit_gaps) здесь не пересобираются: порядок
    # пересборки задаёт main() (заказ названных салонов — у каждого перед записью его успеха,
    # полный проход — один раз в конце; долг 23T).

    # Витрины Мессенджера (ARCH-034) считаются на уровне цикла main() — для
    # обеих редакций один раз (I-3, I-13), вне зависимости от наличия визитов.

    # pulse_truth Block 3.1 (4XT): итоговая строка b_sync_log получает число строк метрик клиентов,
    # записанных за этот прогон (0 — запись пропущена по меткам отмены Ами), а не пустое значение.
    return n_metrics

def _altegio_visits_from_raw(c: dict) -> int:
    """pain_fixes Block 4.3 (ответ владельца 12): число визитов Altegio из сырья клиента —
    raw_data.visits, при его отсутствии raw_data.visits_count; нет числа — 0. То же выражение,
    что прежде стояло в синхронизации (_parse_client_row в etl/b_sync_altegio.py)."""
    v = c.get("altegio_visits") or c.get("altegio_visits_count")
    try:
        return int(v)
    except (TypeError, ValueError):
        return 0


def _drop_stale_client_metrics(sb_client: SupabaseClient, ph: str, company_id: int,
                               counted_cids: set) -> None:
    """Снятие строк b_client_metrics клиентов, которым этой ночью строка не пишется.

    pain_fixes Block 4.3 (X22, ответ владельца 41) обобщает снятие блока 2.6 (N9A, ответ 2.1):
    клиент без единой записи в счёте — все записи удалены, отменены через Ами или в нашей
    истории их нет вовсе — для расчёта клиент без визитов, и расчёт представляет его отсутствием
    строки. Прежняя строка (вчерашние визиты, неявка 100% по старому правилу) иначе осталась бы
    навсегда. Снимается всякая строка салона, номера клиента которой нет среди строк, посчитанных
    этой ночью (counted_cids). Зовётся только при полном чтении визитов, меток отмены Ами и
    клиентов. Чтение строк метрик оборвалось — этой ночью ничего не снимается."""
    errors_before = _ERRORS
    existing = sb_fetch_all(
        sb_client, ph, "b_client_metrics", company_id,
        "altegio_client_id",
        order_by=["altegio_client_id"],   # UNIQUE (altegio_client_id, company_id)
    )
    if _ERRORS != errors_before:
        warn(ph, "b_client_metrics: снятие строк клиентов без визитов в счёте пропущено — "
                 "чтение строк метрик оборвалось")
        return
    drop = sorted({m.get("altegio_client_id") for m in existing
                   if m.get("altegio_client_id") and m.get("altegio_client_id") not in counted_cids})
    info(ph, f"b_client_metrics: строк клиентов без визитов в счёте к снятию — {len(drop)}")
    if not drop:
        return
    if DRY_RUN:
        dry_log(ph, f"SKIP DELETE b_client_metrics ({len(drop)} клиентов без визитов в счёте)")
        return
    for i in range(0, len(drop), SB_BATCH):
        batch = drop[i:i + SB_BATCH]
        t0 = time.monotonic()
        try:
            (sb_client.table("b_client_metrics")
             .delete()
             .eq("company_id", company_id)
             .in_("altegio_client_id", batch)
             .execute())
            sb_log(ph, "b_client_metrics", f"DEL no-visits b{i//SB_BATCH+1}", len(batch),
                   (time.monotonic() - t0) * 1000)
        except Exception as e:
            err(ph, f"b_client_metrics: снятие строк клиентов без визитов в счёте: {e}")
            return


def _refresh_materialized_views(sb_client: SupabaseClient, ph: str) -> Optional[bool]:
    """
    Вызывает b_fn_refresh_mv() — обновляет b_mv_churn_risk и b_mv_visit_gaps.
    Зовёт main(), когда расчёт метрик салона с Altegio вернулся без исключения. Заказ названных
    салонов (CALC_COMPANIES не all): у каждого салона сразу после расчёта, до записи его успеха
    в b_sync_log, — по строке успеха доводка подключения признаёт салон готовым. Полный проход
    (all): один раз после всех салонов (долг 23T), в том числе при прерывании, если хоть один
    салон досчитан. Сбой — предупреждение, не ошибка.
    DRY_RUN: пропускается.
    Возвращает True (выполнено), False (сбой — по нему скелет полного прохода несёт mv_refresh_failed)
    либо None (пропущено сухим прогоном).
    """
    if DRY_RUN:
        dry_log(ph, "SKIP b_fn_refresh_mv (dry_run)")
        return None
    t0 = time.monotonic()
    try:
        sb_client.rpc("b_fn_refresh_mv").execute()
        ms = (time.monotonic() - t0) * 1000
        ok(ph, f"b_fn_refresh_mv: выполнено  {ms:.0f}ms")
        return True
    except Exception as e:
        warn(ph, f"b_fn_refresh_mv: ошибка (некритично) — {e}")
        return False



# =============================================================================
# SERVICE CYCLE — b_client_service_cycle + b_service_ext  (ARCH-017 п.2.2)
# =============================================================================

def _drop_stale_service_cycles(sb_client: SupabaseClient, ph: str, company_id: int,
                               counted_pairs: set) -> None:
    """Снятие строк b_client_service_cycle, пар которых нет среди посчитанных этой ночью.

    service_rhythm Block 2.1 (ARCH-075 FR-2, долг 99K): визит удалён или отменён — пара
    (клиент, услуга) выпала из расчёта, а прежняя строка ритма осталась бы навсегда. Снимается
    всякая строка салона, чья пара (altegio_client_id, altegio_service_id) не входит в
    counted_pairs (ключи per_client_svc). Зовётся только при полном чтении трёх источников пар.
    Чтение строк оборвалось — этой ночью ничего не снимается. Первичный ключ — id."""
    errors_before = _ERRORS
    existing = sb_fetch_all(
        sb_client, ph, "b_client_service_cycle", company_id,
        "id,altegio_client_id,altegio_service_id",
        order_by=["id"],   # PK b_client_service_cycle_pkey (id)
    )
    if _ERRORS != errors_before:
        warn(ph, "b_client_service_cycle: снятие выпавших строк ритма пропущено — "
                 "чтение строк ритма оборвалось")
        return
    drop = sorted({r["id"] for r in existing
                   if r.get("id") is not None
                   and (r.get("altegio_client_id"), r.get("altegio_service_id")) not in counted_pairs})
    info(ph, f"b_client_service_cycle: выпавших строк ритма к снятию — {len(drop)}")
    if not drop:
        return
    if DRY_RUN:
        dry_log(ph, f"SKIP DELETE b_client_service_cycle ({len(drop)} выпавших строк ритма)")
        return
    for i in range(0, len(drop), SB_BATCH):
        batch = drop[i:i + SB_BATCH]
        t0 = time.monotonic()
        try:
            (sb_client.table("b_client_service_cycle")
             .delete()
             .eq("company_id", company_id)
             .in_("id", batch)
             .execute())
            sb_log(ph, "b_client_service_cycle", f"DEL stale b{i//SB_BATCH+1}", len(batch),
                   (time.monotonic() - t0) * 1000)
        except Exception as e:
            err(ph, f"b_client_service_cycle: снятие выпавших строк ритма: {e}")
            return


def _clear_stale_service_ext(sb_client: SupabaseClient, ph: str, company_id: int,
                             counted_sids: set) -> None:
    """Очистка посчитанного срока повтора у услуг, выпавших из расчёта этой ночи.

    chain_send_fixes Block 5.1 (долг 99K, вторая половина): у услуги не осталось ни одного дня
    прихода — удалён или отменён последний визит, — а прежние calc_cycle_days, calc_repeat_rate и
    calc_repeat_count остались бы в b_service_ext навсегда, и экран услуг показывал бы срок, которого
    в данных нет. Строка не удаляется: в ней живут настройки салона (cycle_days, source) и calc_cv,
    который пишет пересчёт сервера. Услуге, чьего номера нет среди посчитанных этой ночью
    (counted_sids — ключи per_salon_svc) и у которой хоть одно из трёх полей не пусто, вставкой с
    заменой пишутся ровно три поля со значением None и calculated_at — момент очистки; прочих
    колонок в строке нет, потому они не трогаются. Уже пустые строки не переписываются.
    Зовётся только при полном чтении трёх источников пар. Чтение строк оборвалось либо в
    прочитанном повтор номера услуги — этой ночью ничего не очищается. Первичный ключ —
    service_ext_id."""
    errors_before = _ERRORS
    existing = sb_fetch_all(
        sb_client, ph, "b_service_ext", company_id,
        "altegio_service_id,calc_cycle_days,calc_repeat_rate,calc_repeat_count",
        order_by=["service_ext_id"],   # PK b_service_ext_pkey (service_ext_id)
    )
    if _ERRORS != errors_before:
        warn(ph, "b_service_ext: очистка сроков выпавших услуг пропущена — "
                 "чтение строк сроков оборвалось")
        return
    existing_sids = [r.get("altegio_service_id") for r in existing]
    if len(existing_sids) != len(set(existing_sids)):
        warn(ph, "b_service_ext: очистка сроков выпавших услуг пропущена — "
                 "в прочитанном повтор номера услуги, чтение недостоверно")
        return
    calc_fields = ("calc_cycle_days", "calc_repeat_rate", "calc_repeat_count")
    cleared_at = now_iso()
    clear_rows: List[dict] = []
    for r in existing:
        sid = r.get("altegio_service_id")
        if sid is None or sid in counted_sids:
            continue
        if all(r.get(f) is None for f in calc_fields):
            continue
        clear_rows.append({
            "company_id":         company_id,
            "altegio_service_id": sid,
            "calc_cycle_days":    None,
            "calc_repeat_rate":   None,
            "calc_repeat_count":  None,
            "calculated_at":      cleared_at,
        })
    info(ph, f"b_service_ext: услуг без приходов с прежним сроком повтора к очистке — {len(clear_rows)}")
    if not clear_rows:
        return
    sb_upsert_batch(
        sb_client, ph, "b_service_ext", clear_rows,
        on_conflict="company_id,altegio_service_id",
    )


def calc_service_cycles(
    client: SupabaseClient,
    company_id: int,
    by_client: Dict[int, List[dict]],
    svc_by_record: Dict[int, List[int]],
    delete_stale: bool,
) -> None:
    """
    Расчёт цикла посещений по каждой паре (клиент × услуга) и по каждой услуге
    в целом по салону.

    service_rhythm Block 2.1 (ARCH-075 FR-1): цикл — середина ряда (медиана) промежутков между
    днями прихода, округлённая встроенным round до целого дня (половина — к чётному); прежде
    считалось среднее. Для услуги в салоне — середина одного общего ряда промежутков всех
    клиентов, повторявших услугу (не середина клиентских середин). Имена колонок прежние.

    Использует уже загруженные данные — без дополнительных запросов к БД, кроме чтения строк
    b_client_service_cycle (ключи) и b_service_ext (сроки) для уборки выпавшего (только при
    delete_stale).

    delete_stale (ARCH-075 FR-2): True — только когда полностью прочитаны визиты салона, строки
    услуг визитов и метки отмены Ами; тогда строки b_client_service_cycle, пары которых этой
    ночью не посчитаны, стираются. Строки b_service_ext не удаляются — в таблице живут
    настройки салона, — но посчитанный срок выпавших услуг (calc_cycle_days, calc_repeat_rate,
    calc_repeat_count) очищается (chain_send_fixes Block 5.1, _clear_stale_service_ext).

    Пишет в:
      b_client_service_cycle — цикл (середина ряда) каждого клиента по каждой услуге
      b_service_ext          — цикл (середина ряда) услуги по всему салону (calc_* поля)
    """
    ph = "service_cycles"
    today = datetime.date.today()

    # ── Группировка визитов по (client, service) и по service ─────────────────
    # per_client_svc: {(altegio_client_id, altegio_service_id): [visit_date, ...]}
    per_client_svc: Dict[tuple, List[str]] = {}
    # per_salon_svc:  {altegio_service_id: {altegio_client_id: [visit_date, ...]}}
    per_salon_svc: Dict[int, Dict[int, List[str]]] = {}

    for cid, visits in by_client.items():
        for v in visits:
            if v.get("attendance") not in ATTENDANCE_COMPLETED:
                continue
            vdate = v.get("visit_date")
            rid   = v.get("altegio_record_id")
            if not vdate or not rid:
                continue
            for sid in svc_by_record.get(rid, []):
                per_client_svc.setdefault((cid, sid), []).append(vdate)
                per_salon_svc.setdefault(sid, {}).setdefault(cid, []).append(vdate)

    # ── b_client_service_cycle ─────────────────────────────────────────────────
    cycle_rows: List[dict] = []
    for (cid, sid), dates in per_client_svc.items():
        dates_sorted    = sorted(set(dates))
        visit_count     = len(dates_sorted)
        last_visit_date = dates_sorted[-1]

        avg_cycle_days      = None
        next_expected_visit = None

        if visit_count >= 2:
            gaps: List[int] = []
            for i in range(1, len(dates_sorted)):
                try:
                    g = (datetime.date.fromisoformat(dates_sorted[i]) -
                         datetime.date.fromisoformat(dates_sorted[i - 1])).days
                    if g > 0:
                        gaps.append(g)
                except ValueError:
                    pass
            if gaps:
                # service_rhythm Block 2.1 (ARCH-075 FR-1): середина ряда, не среднее
                avg_cycle_days = round(_stats.median(gaps))
                try:
                    nxt = (datetime.date.fromisoformat(last_visit_date) +
                           datetime.timedelta(days=avg_cycle_days))
                    next_expected_visit = nxt.isoformat()
                except ValueError:
                    pass

        cycle_rows.append({
            "company_id":          company_id,
            "altegio_client_id":   cid,
            "altegio_service_id":  sid,
            "visit_count":         visit_count,
            "avg_cycle_days":      avg_cycle_days,
            "last_visit_date":     last_visit_date,
            "next_expected_visit": next_expected_visit,
            "calculated_at":       now_iso(),
        })

    with_cycle = sum(1 for r in cycle_rows if r["avg_cycle_days"])
    info(ph, f"b_client_service_cycle: {len(cycle_rows)} пар клиент×услуга  "
             f"(с циклом — серединой ряда промежутков при ≥2 днях прихода: {with_cycle})")

    n_cycles = sb_upsert_batch(
        client, ph, "b_client_service_cycle", cycle_rows,
        on_conflict="company_id,altegio_client_id,altegio_service_id",
    )
    if not DRY_RUN:
        ok(ph, f"b_client_service_cycle: записано {n_cycles}")

    # service_rhythm Block 2.1 (ARCH-075 FR-2, долг 99K): выпавшие пары снимаются только при полном
    # чтении трёх источников пар (визиты, строки услуг, метки отмены Ами) — урезанный расчёт иначе
    # стёр бы настоящие строки.
    if delete_stale:
        _drop_stale_service_cycles(client, ph, company_id, set(per_client_svc))
    else:
        # chain_send_fixes Block 5.1: тем же условием держится и очистка сроков выпавших услуг
        # b_service_ext (ниже, после записи ext_rows) — одно предупреждение на оба шага.
        warn(ph, "b_client_service_cycle: строки ритма, выпавшие из расчёта, этой ночью не стираются, "
                 "и сроки выпавших услуг b_service_ext не очищаются — "
                 "визиты, строки услуг или метки отмены Ами прочитаны не полностью")

    # ── b_service_ext ──────────────────────────────────────────────────────────
    ext_rows: List[dict] = []
    for sid, clients_map in per_salon_svc.items():
        total_clients  = len(clients_map)
        repeat_clients = 0
        salon_gaps:    List[int] = []

        for cid, dates in clients_map.items():
            dates_sorted = sorted(set(dates))
            if len(dates_sorted) < 2:
                continue
            repeat_clients += 1
            for i in range(1, len(dates_sorted)):
                try:
                    g = (datetime.date.fromisoformat(dates_sorted[i]) -
                         datetime.date.fromisoformat(dates_sorted[i - 1])).days
                    if g > 0:
                        salon_gaps.append(g)
                except ValueError:
                    pass

        # service_rhythm Block 2.1 (ARCH-075 FR-1): середина одного общего ряда промежутков
        calc_cycle_days   = round(_stats.median(salon_gaps)) if salon_gaps else None
        calc_repeat_rate  = round(repeat_clients / total_clients, 2) if total_clients > 0 else None
        calc_repeat_count = repeat_clients

        ext_rows.append({
            "company_id":         company_id,
            "altegio_service_id": sid,
            "calc_cycle_days":    calc_cycle_days,
            "calc_repeat_rate":   calc_repeat_rate,
            "calc_repeat_count":  calc_repeat_count,
            "calculated_at":      now_iso(),
        })

    with_calc = sum(1 for r in ext_rows if r["calc_cycle_days"])
    info(ph, f"b_service_ext: {len(ext_rows)} услуг  "
             f"(с расчётным циклом — серединой ряда промежутков: {with_calc})")

    n_ext = sb_upsert_batch(
        client, ph, "b_service_ext", ext_rows,
        on_conflict="company_id,altegio_service_id",
    )
    if not DRY_RUN:
        ok(ph, f"b_service_ext: записано {n_ext}")

    # chain_send_fixes Block 5.1 (долг 99K): услуге, по которой этой ночью не осталось дней прихода,
    # посчитанный срок очищается (строка остаётся) — только при полном чтении, как уборка ритма выше.
    if delete_stale:
        _clear_stale_service_ext(client, ph, company_id, set(per_salon_svc))


# =============================================================================
# AGG FUNCTIONS — заполнение b_agg_* таблиц
# =============================================================================

def _agg_upsert(client: SupabaseClient, ph: str, table: str,
                rows: list, conflict: str) -> int:
    """Вспомогательный upsert для agg-таблиц."""
    if not rows:
        return 0
    if DRY_RUN:
        dry_log(ph, f"SKIP upsert {table} ({len(rows)} rows)")
        return len(rows)
    t0 = time.monotonic()
    try:
        resp = client.table(table).upsert(rows, on_conflict=conflict).execute()
        ms = (time.monotonic() - t0) * 1000
        n = len(resp.data) if resp.data else len(rows)
        sb_log(ph, table, "UPSERT", n, ms)
        return n
    except Exception as e:
        err(ph, f"agg upsert {table}: {e}")
        return 0


def calc_agg_salon_summary(sb_client: SupabaseClient, company_id: int,
                           clients_rows: list, metrics_rows: list) -> None:
    """
    Заполняет b_agg_salon_summary — 1 строка на компанию.

    Считает ФАКТЫ по всей клиентской базе, без отсечки «активной базы».

    Поля здоровья базы (total_clients, no_*, anomaly_name, duplicate_phones,
    health_score) больше НЕ являются источником для экранов: их считает на чтении
    server/services/salon-health.ts — по актуальным настройкам салона (активная база
    + исключённые клиенты). Здесь они остаются как факт по всей базе.

    ПРАВИЛО-БЛИЗНЕЦ: отсечка «активной базы» (churn.exclude_after_days) применяется
    только на сервере, в момент показа — см. getExcludeAfterDays() в
    server/lib/company-settings.ts. Возврат отсечки сюда = два читателя одной настройки
    и молчаливый разъезд цифр между экраном и ночным агрегатом.
    """
    ph = "agg_salon"
    try:
        name_re_digits = re.compile(r"\d")
        bad_names = {"мама", "клиент", "тест"}

        no_birthday = no_gender = no_phone = no_email = anomaly_name = 0
        phone_counts: dict = {}

        metric_ids = {m["altegio_client_id"] for m in metrics_rows}
        active_clients = [
            c for c in clients_rows
            if not c.get("is_deleted") and c.get("altegio_client_id") in metric_ids
        ]
        info(ph, f"clients_with_metrics={len(active_clients)} (без отсечки активной базы — она на чтении)")

        for c in active_clients:
            if not c.get("birth_date"):
                no_birthday += 1
            g = c.get("gender")
            if g is None or g == 0:
                no_gender += 1
            if not c.get("phone"):
                no_phone += 1
            if not c.get("email"):
                no_email += 1
            n = (c.get("name") or "").lower()
            if name_re_digits.search(n) or len(n) < 2 or any(w in n for w in bad_names):
                anomaly_name += 1
            pn = c.get("phone_normalized")
            if pn:
                phone_counts[pn] = phone_counts.get(pn, 0) + 1

        duplicate_phones = sum(1 for v in phone_counts.values() if v > 1)
        total_clients = len(active_clients)

        max_issues = total_clients * 5
        issues_sum = no_birthday + no_gender + no_phone + no_email + anomaly_name
        health_score = round(100 - (issues_sum / max_issues * 100)) if max_issues > 0 else 100

        intervals = [float(m["avg_interval_days"])
                     for m in metrics_rows
                     if m.get("avg_interval_days") and float(m["avg_interval_days"]) >= 7]
        avg_interval = round(sum(intervals) / len(intervals), 1) if intervals else None

        checks = [float(m["avg_check"]) for m in metrics_rows if m.get("avg_check")]
        avg_check = round(sum(checks) / len(checks), 2) if checks else None

        ltvs = [float(m.get("total_spent") or 0) for m in metrics_rows]
        avg_ltv = round(sum(ltvs) / len(ltvs), 2) if ltvs else None

        active_30  = sum(1 for m in metrics_rows if (m.get("recency_days") or 9999) <= 30)
        active_90  = sum(1 for m in metrics_rows if (m.get("recency_days") or 9999) <= 90)
        active_180 = sum(1 for m in metrics_rows if (m.get("recency_days") or 9999) <= 180)

        # Счётчики по уровням риска — по всей базе (отсечка активной базы теперь на чтении).
        # Их не читает ни один экран и ни один сервис — оставлены как факт до отдельной уборки.
        churn_high = sum(1 for m in metrics_rows if m.get("churn_risk") == "high")
        churn_med  = sum(1 for m in metrics_rows if m.get("churn_risk") == "medium")
        churn_ch   = sum(1 for m in metrics_rows if m.get("churn_risk") == "churned")

        row = {
            "company_id":          company_id,
            "calculated_at":       now_iso(),
            "total_clients":       total_clients,
            "no_birthday":         no_birthday,
            "no_gender":           no_gender,
            "no_phone":            no_phone,
            "no_email":            no_email,
            "anomaly_name":        anomaly_name,
            "duplicate_phones":    duplicate_phones,
            "health_score":        health_score,
            "avg_interval_days":   avg_interval,
            "avg_check_salon":     avg_check,
            "avg_ltv_salon":       avg_ltv,
            "active_clients_30d":  active_30,
            "active_clients_90d":  active_90,
            "active_clients_180d": active_180,
            "churn_high_count":    churn_high,
            "churn_medium_count":  churn_med,
            "churn_churned_count": churn_ch,
        }
        _agg_upsert(sb_client, ph, "b_agg_salon_summary", [row], "company_id")
        ok(ph, f"b_agg_salon_summary: 1 строка  health_score={health_score}  "
               f"total_clients={total_clients}")
    except Exception as e:
        err(ph, f"calc_agg_salon_summary: {e}")


def calc_agg_rfm_segments(sb_client: SupabaseClient, company_id: int,
                           metrics_rows: list) -> None:
    """
    Заполняет b_agg_rfm_segments — до 7 строк на компанию.
    Фильтр: completed_visits >= 2.
    """
    ph = "agg_rfm"
    try:
        segments: dict = {}
        total = 0
        for m in metrics_rows:
            if (m.get("completed_visits") or 0) < 2:
                continue
            seg = m.get("rfm_segment")
            if not seg:
                continue   # «данных нет» (приходов не было) — в агрегат групп не входит

            if seg not in segments:
                segments[seg] = {"count": 0, "checks": [], "ltvs": [], "visits": []}
            segments[seg]["count"] += 1
            total += 1
            if m.get("avg_check"):
                segments[seg]["checks"].append(float(m["avg_check"]))
            if m.get("total_spent"):
                segments[seg]["ltvs"].append(float(m["total_spent"]))
            if m.get("completed_visits"):
                segments[seg]["visits"].append(float(m["completed_visits"]))

        rows = []
        for seg, d in segments.items():
            rows.append({
                "company_id":    company_id,
                "segment":       seg,
                "client_count":  d["count"],
                "pct":           round(100 * d["count"] / total, 1) if total else 0,
                "avg_check":     round(sum(d["checks"]) / len(d["checks"]), 2) if d["checks"] else None,
                "avg_ltv":       round(sum(d["ltvs"])   / len(d["ltvs"]),   2) if d["ltvs"]   else None,
                "avg_visits":    round(sum(d["visits"])  / len(d["visits"]),  1) if d["visits"]  else None,
                "calculated_at": now_iso(),
            })

        # Вставка-с-обновлением идёт по паре «салон + сегмент» и НИЧЕГО не удаляет:
        # группа, из которой клиенты вышли, осталась бы лежать со старой долей рядом
        # со свежими, и сумма долей на экране превысила бы сто процентов (Д-083; живой
        # случай 2026-08-29 — у одного из салонов строка Lost месячной давности давала 107,5%).
        # Удаляем УЗКО, только исчезнувшие группы: сплошное удаление перед вставкой, как
        # у b_agg_crosssell ниже, открывает окно, в котором читающий салон видит пустую
        # сегментацию. Пустой rows значит «групп в расчёте не осталось» — тогда чистим все.
        if DRY_RUN:
            dry_log(ph, f"SKIP DELETE stale b_agg_rfm_segments (групп в расчёте: {len(rows)})")
        else:
            try:
                t0 = time.monotonic()
                q = sb_client.table("b_agg_rfm_segments").delete().eq("company_id", company_id)
                if rows:
                    q = q.not_.in_("segment", [r["segment"] for r in rows])
                resp = q.execute()
                ms = (time.monotonic() - t0) * 1000
                sb_log(ph, "b_agg_rfm_segments", "DELETE stale",
                       len(resp.data) if resp.data else 0, ms)
            except Exception as e:
                err(ph, f"delete stale b_agg_rfm_segments: {e}")

        _agg_upsert(sb_client, ph, "b_agg_rfm_segments", rows, "company_id,segment")
        ok(ph, f"b_agg_rfm_segments: {len(rows)} сегментов  total_analyzed={total}")
    except Exception as e:
        err(ph, f"calc_agg_rfm_segments: {e}")


def calc_agg_crosssell(sb_client: SupabaseClient, company_id: int,
                        visit_services_rows: list, top_n: int = 50) -> None:
    """
    Заполняет b_agg_crosssell — топ-N пар услуг, купленных вместе в одном визите.
    """
    ph = "agg_crosssell"
    try:
        # Группируем услуги по записи (sid -> (title, amount))
        by_record: dict = {}
        for vs in visit_services_rows:
            rid = vs.get("altegio_record_id")
            sid = vs.get("altegio_service_id")
            if not rid or not sid:
                continue
            title = vs.get("service_title") or f"Услуга #{sid}"
            amount = float(vs.get("amount") or 0)
            if rid not in by_record:
                by_record[rid] = {}
            by_record[rid][int(sid)] = (title, amount)

        # Подсчёт пар + суммирование выручки услуги B
        pair_counts: dict = {}
        for services_dict in by_record.values():
            unique = sorted(services_dict.items())  # [(sid, (title, amount)), ...]
            if len(unique) < 2:
                continue
            for i in range(len(unique)):
                for j in range(i + 1, len(unique)):
                    a_id, (a_title, _a_amount) = unique[i]
                    b_id, (b_title, b_amount) = unique[j]
                    key = (a_id, b_id)
                    if key not in pair_counts:
                        pair_counts[key] = {
                            "service_a_id":   a_id,
                            "service_b_id":   b_id,
                            "service_a_name": a_title,
                            "service_b_name": b_title,
                            "co_orders":      0,
                            "total_b_revenue": 0.0,
                        }
                    pair_counts[key]["co_orders"] += 1
                    pair_counts[key]["total_b_revenue"] += b_amount

        total_records = len(by_record)
        sorted_pairs  = sorted(pair_counts.values(),
                               key=lambda x: x["co_orders"], reverse=True)[:top_n]

        rows = []
        for rank, p in enumerate(sorted_pairs, start=1):
            co = p["co_orders"]
            rows.append({
                "company_id":     company_id,
                "service_a_id":   p["service_a_id"],
                "service_b_id":   p["service_b_id"],
                "service_a_name": p["service_a_name"],
                "service_b_name": p["service_b_name"],
                "co_orders":      co,
                "pair_rate_pct":  round(100 * co / total_records, 1)
                                  if total_records else 0,
                "avg_service_b_revenue": round(p["total_b_revenue"] / co, 2)
                                         if co else 0,
                "rank":           rank,
                "calculated_at":  now_iso(),
            })

        # DELETE перед INSERT: устаревшие пары не удаляются через upsert
        if not DRY_RUN:
            try:
                t0 = time.monotonic()
                sb_client.table("b_agg_crosssell").delete().eq(
                    "company_id", company_id).execute()
                ms = (time.monotonic() - t0) * 1000
                sb_log(ph, "b_agg_crosssell", "DELETE old", 0, ms)
            except Exception as e:
                err(ph, f"delete b_agg_crosssell: {e}")

        if rows:
            _agg_upsert(sb_client, ph, "b_agg_crosssell", rows,
                        "company_id,service_a_id,service_b_id")
        ok(ph, f"b_agg_crosssell: {len(rows)} пар (из {len(pair_counts)} уникальных)")
    except Exception as e:
        err(ph, f"calc_agg_crosssell: {e}")


def calc_agg_entry_ltv(sb_client: SupabaseClient, company_id: int,
                        visits_rows: list, visit_services_rows: list,
                        metrics_rows: list,
                        first_visit_rids: Optional[set] = None,
                        delete_stale: bool = False) -> None:
    """
    Заполняет b_agg_entry_ltv — LTV клиентов сгруппированный по входной услуге (первый визит).

    first_visit_rids — набор первых визитов, посчитанный этой ночью в фазе 8 по правилу
    _sort_visits_for_flags (webhook_kinds блок 2.3а, ответ владельца 21). Признак
    is_first_visit в visits_rows прочитан в фазе 1, ДО пересчёта, и несёт вчерашнее
    значение. None — набор этой ночи недостоверен (чтение фазы 8 оборвалось или дало
    повторы): тогда признак берётся из прочитанных визитов, как было до блока 2.3а.
    """
    ph = "agg_entry_ltv"
    try:
        # Первые визиты: record_id → client_id
        first_visit_map: dict = {}
        for v in visits_rows:
            is_first = (v.get("altegio_record_id") in first_visit_rids
                        if first_visit_rids is not None
                        else v.get("is_first_visit"))
            if (is_first and
                    v.get("attendance") in ATTENDANCE_COMPLETED and
                    not v.get("is_deleted") and
                    v.get("altegio_record_id") and
                    v.get("altegio_client_id")):
                first_visit_map[v["altegio_record_id"]] = v["altegio_client_id"]

        # Метрики клиентов: client_id → данные
        client_metrics: dict = {m["altegio_client_id"]: m for m in metrics_rows
                                 if m.get("altegio_client_id")}

        # pain_fixes Block 4.3 (JV3, решение сессии по мандату, развилка 22 ленты серии): средний
        # чек входной услуги — как у клиента в calc_metrics: сумма чеков пришедших визитов на число
        # приходов. Пришедший визит — то же основание, что список completed в calc_metrics:
        # attendance в ATTENDANCE_COMPLETED, дата визита есть, запись не удалена (отменённая через
        # Ами несёт -1 и сюда не попадает). Число приходов клиента — completed_visits его метрики,
        # посчитанное по тому же списку; сумма чеков строкой метрики не несётся и собирается здесь.
        appeared_sum_by_client: dict = {}
        for v in visits_rows:
            cid = v.get("altegio_client_id")
            if (cid and not v.get("is_deleted")
                    and v.get("attendance") in ATTENDANCE_COMPLETED
                    and v.get("visit_date")):
                appeared_sum_by_client[cid] = (appeared_sum_by_client.get(cid, 0.0)
                                               + float(v.get("total_sum") or 0))

        # Услуги в первых визитах
        service_stats: dict = {}
        for vs in visit_services_rows:
            rid = vs.get("altegio_record_id")
            sid = vs.get("altegio_service_id")
            if not rid or not sid or rid not in first_visit_map:
                continue
            client_id = first_visit_map[rid]
            m = client_metrics.get(client_id)
            if not m:
                continue

            if sid not in service_stats:
                service_stats[sid] = {
                    "service_name": vs.get("service_title") or f"Услуга #{sid}",
                    "clients":      set(),
                    "ltvs":          [],
                    "appeared_list": [],
                    "appeared_sums": [],
                    "segments":      {},
                }
            s = service_stats[sid]
            if client_id in s["clients"]:
                continue  # каждый клиент считается один раз
            s["clients"].add(client_id)
            s["ltvs"].append(float(m.get("ltv_actual") or m.get("total_spent") or 0))
            s["appeared_list"].append(float(m.get("completed_visits") or 0))
            s["appeared_sums"].append(appeared_sum_by_client.get(client_id, 0.0))
            seg = m.get("rfm_segment")
            if seg:
                s["segments"][seg] = s["segments"].get(seg, 0) + 1

        def _median(vals: list) -> float:
            if not vals:
                return 0.0
            sv = sorted(vals)
            mid = len(sv) // 2
            return round(sv[mid] if len(sv) % 2 else (sv[mid - 1] + sv[mid]) / 2, 2)

        rows = []
        for sid, s in service_stats.items():
            cnt = len(s["clients"])
            if cnt < 2:
                continue
            top_seg = max(s["segments"], key=s["segments"].get) if s["segments"] else None
            # JV3: «Ср. визитов» — среднее число приходов; средний чек — чеки приходов на приходы.
            appeared_total     = sum(s["appeared_list"])
            appeared_sum_total = sum(s["appeared_sums"])
            rows.append({
                "company_id":     company_id,
                "service_id":     int(sid),
                "service_name":   s["service_name"],
                "entry_clients":  cnt,
                "avg_client_ltv": round(sum(s["ltvs"]) / cnt, 2) if cnt else None,
                "median_ltv":     _median(s["ltvs"]),
                "avg_visits":     round(appeared_total / cnt, 1) if cnt else None,
                "avg_check":      round(appeared_sum_total / appeared_total, 2)
                                  if appeared_total else None,
                "top_rfm_segment": top_seg,
                "calculated_at":  now_iso(),
            })

        rows.sort(key=lambda x: x.get("avg_client_ltv") or 0, reverse=True)
        # pain_fixes Block 5.2 (находка пробы 4.3): вставка с заменой не снимает строку услуги,
        # которая этой ночью входной не вышла, — у одного из салонов строка июля висела на вкладке
        # входных услуг со средним чеком 0. Удаляем узко, только исчезнувшие услуги, как у
        # b_agg_rfm_segments выше: сплошное удаление перед вставкой открыло бы окно пустой
        # вкладки. Пустой rows — «входных услуг в расчёте не осталось», чистим все строки салона.
        # Удаление — только при delete_stale (полное чтение, решает зовущий); запись с заменой — всегда.
        if not delete_stale:
            warn(ph, "b_agg_entry_ltv: исчезнувшие строки не снимаются — визиты, строки услуг или "
                     "набор первых визитов прочитаны не полностью")
        elif DRY_RUN:
            dry_log(ph, f"SKIP DELETE stale b_agg_entry_ltv (услуг в расчёте: {len(rows)})")
        else:
            try:
                t0 = time.monotonic()
                q = sb_client.table("b_agg_entry_ltv").delete().eq("company_id", company_id)
                if rows:
                    q = q.not_.in_("service_id", [r["service_id"] for r in rows])
                resp = q.execute()
                ms = (time.monotonic() - t0) * 1000
                sb_log(ph, "b_agg_entry_ltv", "DELETE stale",
                       len(resp.data) if resp.data else 0, ms)
            except Exception as e:
                err(ph, f"delete stale b_agg_entry_ltv: {e}")
        _agg_upsert(sb_client, ph, "b_agg_entry_ltv", rows, "company_id,service_id")
        ok(ph, f"b_agg_entry_ltv: {len(rows)} услуг")
    except Exception as e:
        err(ph, f"calc_agg_entry_ltv: {e}")


def calc_agg_staff_summary(sb_client: SupabaseClient, company_id: int,
                            visits_rows: list, employees_rows: list,
                            visit_services_rows: list,
                            period_months: int = 12) -> None:
    """
    Заполняет b_agg_staff_summary — KPI по каждому активному мастеру.
    Неявка — по правилу дома (knowledge/rules/neyavka.md): отметка -1 без отменённых через Ами.
    Отсев удалённых и отменённых через Ами записей идёт у вызывающего (live_visits, _is_gone).
    """
    ph = "agg_staff"
    try:
        cutoff = datetime.date.today() - datetime.timedelta(days=period_months * 30)

        # Имена и специализации сотрудников
        staff_names: dict = {}
        staff_spec:  dict = {}
        for e in employees_rows:
            sid = e.get("altegio_staff_id")
            if sid:
                staff_names[sid] = e.get("name") or "—"
                staff_spec[sid]  = e.get("specialization") or ""

        # Записи с 2+ услугами (для crosssell_pct)
        record_svc_count: dict = {}
        for vs in visit_services_rows:
            rid = vs.get("altegio_record_id")
            if rid:
                record_svc_count[rid] = record_svc_count.get(rid, 0) + 1
        crosssell_records = {rid for rid, cnt in record_svc_count.items() if cnt >= 2}

        # Агрегаты по мастеру
        staff_data: dict = {}
        for v in visits_rows:
            sid      = v.get("altegio_staff_id")
            vdate_s  = v.get("visit_date")
            if not sid or not vdate_s:
                continue
            try:
                vdate = datetime.date.fromisoformat(vdate_s)
            except ValueError:
                continue
            if vdate < cutoff:
                continue

            month_key = vdate.strftime("%Y-%m")
            att = v.get("attendance")
            is_completed = att in ATTENDANCE_COMPLETED
            is_noshow    = att in ATTENDANCE_NOSHOW
            client_id    = v.get("altegio_client_id")
            rid          = v.get("altegio_record_id")

            if sid not in staff_data:
                staff_data[sid] = {
                    "months":          {},
                    "all_clients":     set(),
                    "returning_clients": set(),
                    "total_visits":    0,
                    "total_revenue":   0.0,
                    "noshow_count":    0,
                    "crosssell_count": 0,
                    "completed_count": 0,
                }
            sd = staff_data[sid]

            if is_completed:
                sd["total_visits"]    += 1
                sd["total_revenue"]   += float(v.get("total_sum") or 0)
                sd["completed_count"] += 1
                sd["months"][month_key] = sd["months"].get(month_key, 0) + 1
                if client_id:
                    if client_id in sd["all_clients"]:
                        sd["returning_clients"].add(client_id)
                    sd["all_clients"].add(client_id)
                if rid and rid in crosssell_records:
                    sd["crosssell_count"] += 1
            if is_noshow:
                sd["noshow_count"] += 1

        rows = []
        for sid, sd in staff_data.items():
            if sd["total_visits"] == 0:
                continue

            months_list = sorted(sd["months"].keys())
            n_months = len(months_list)
            visits_per_month = round(sd["total_visits"] / n_months, 1) if n_months else 0

            mom_pct = None
            if len(months_list) >= 2:
                last = sd["months"][months_list[-1]]
                prev = sd["months"][months_list[-2]]
                if prev > 0:
                    mom_pct = round((last - prev) / prev * 100, 1)

            avg_check       = round(sd["total_revenue"] / sd["total_visits"], 2) \
                              if sd["total_visits"] else None
            unique_clients  = len(sd["all_clients"])
            returning       = len(sd["returning_clients"])
            retention_pct   = round(returning / unique_clients * 100, 1) \
                              if unique_clients else None
            total_acts      = sd["completed_count"] + sd["noshow_count"]
            noshow_pct      = round(sd["noshow_count"] / total_acts * 100, 1) \
                              if total_acts else None
            crosssell_pct   = round(sd["crosssell_count"] / sd["completed_count"] * 100, 1) \
                              if sd["completed_count"] else None

            # Паттерн мастера (зеркалит логику server/routes/staff.ts)
            ret = retention_pct or 0
            if ret >= 60 and unique_clients >= 10:
                pattern = "star"
            elif ret < 30 and unique_clients >= 5:
                pattern = "leaky_bucket"
            elif ret >= 50 and unique_clients < 10:
                pattern = "hidden_potential"
            elif (crosssell_pct or 0) < 20 and sd["total_visits"] >= 10:
                pattern = "no_sales"
            else:
                pattern = "ok"

            rows.append({
                "company_id":        company_id,
                "altegio_staff_id":  int(sid),
                "staff_name":        staff_names.get(sid, "—"),
                "specialization":    staff_spec.get(sid, ""),
                "period_months":     period_months,
                "total_visits":      sd["total_visits"],
                "visits_per_month":  visits_per_month,
                "mom_pct":           mom_pct,
                "avg_check":         avg_check,
                "total_revenue":     round(sd["total_revenue"], 2),
                "unique_clients":    unique_clients,
                "returning_clients": returning,
                "retention_rate_pct": retention_pct,
                "noshow_count":      sd["noshow_count"],
                "noshow_pct":        noshow_pct,
                "crosssell_pct":     crosssell_pct,
                "pattern":           pattern,
                "calculated_at":     now_iso(),
            })

        _agg_upsert(sb_client, ph, "b_agg_staff_summary", rows,
                    "company_id,altegio_staff_id")
        ok(ph, f"b_agg_staff_summary: {len(rows)} мастеров")
    except Exception as e:
        err(ph, f"calc_agg_staff_summary: {e}")


# =============================================================================
# MESSENGER ANALYTICS — посуточные витрины Мессенджера  (ARCH-034)
# =============================================================================

def _messenger_company_tz(sb_client: SupabaseClient, company_id: int):
    """
    Часовой пояс компании из b_company (нарезка суток в tz, ARCH-034 п.3).
    Валидация через zoneinfo; fallback Asia/Nicosia (дефолт колонки), затем UTC.
    Читаем tz с нуля — в b_calc_metrics нет своей tz-утилиты (D-006).
    """
    from zoneinfo import ZoneInfo
    tzname = None
    try:
        resp = (sb_client.table("b_company").select("timezone")
                .eq("company_id", company_id).maybe_single().execute())
        if resp.data:
            tzname = resp.data.get("timezone")
    except Exception:
        tzname = None
    for cand in (tzname, "Asia/Nicosia"):
        if not cand:
            continue
        try:
            return ZoneInfo(cand)
        except Exception:
            continue
    return datetime.timezone.utc


def _parse_event_at(raw: Optional[str]) -> Optional[datetime.datetime]:
    """ISO timestamptz из PostgREST → aware datetime (UTC). None при сбое."""
    if not raw:
        return None
    s = raw.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        dt = datetime.datetime.fromisoformat(s)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=datetime.timezone.utc)
    return dt


def _classify_responder(sent_by_kind: Optional[str],
                        sent_by_user_id: Optional[str],
                        copilot_sent: bool = False) -> Optional[str]:
    """
    Кто отдал ответ → responder_ref (ARCH-034 «Классификация отвечающего», I-16).
    None = исключить из расчёта (broadcast, I-15).
      отправлено по подсказке Ами без правки → 'ami_copilot' (ARCH-068 FR-26): сообщение, на
                                которое ссылается черновик Ами со статусом 'sent' (copilot_sent);
      admin / operator_device → uuid живого (нет uuid → 'system' catch-all, D-001);
      ai / chain              → 'ami';
      system / NULL / прочее   → 'system' (catch-all неживых/не-Ами).
    Отправка с правкой ('edited') остаётся ответом сотрудника. Отвечающего 'ami_copilot' сервер
    сливает в строку 'ami' таблицы «Команда» отчёта (FR-29), а «обычно отвечаем» и «ждали дольше
    15 мин» берут его наравне с сотрудниками (FR-32).
    Сырой автор 'system' сюда из сшивки пар не доходит: его отсеивает
    _outbound_is_not_reply (ARCH-057 FR-22) до вызова.
    emulator/historical отсеяны выше флагами is_test/is_simulated/is_historical.
    responder_ref НИКОГДА не NULL (компонент PK витрины).
    """
    kind = (sent_by_kind or "").strip()
    if kind == "broadcast":
        return None
    if copilot_sent:
        return "ami_copilot"
    if kind in ("admin", "operator_device"):
        return str(sent_by_user_id) if sent_by_user_id else "system"
    if kind in ("ai", "chain"):
        return "ami"
    return "system"


# Статусы исходящего, которое не ушло (ARCH-061 FR-29): не отправилось ('failed') или сознательно
# не отправлено ('skipped'). Хозяин перечня — server/services/dialog-needs-attention.ts,
# NOT_DELIVERED_STATUSES; здесь его вторая запись, правится вместе с ним.
_NOT_DELIVERED_STATUSES = ("failed", "skipped")


def _outbound_is_not_reply(sent_by_kind: Optional[str],
                           status: Optional[str]) -> bool:
    """
    Исходящее не считается ответом (ARCH-057 FR-22, инвариант И-11) — ВТОРАЯ ЗАПИСЬ определения.

    Первая запись живёт на сервере: server/services/dialog-needs-attention.ts
    (outboundNotAReplySql / isOutboundNotAReply) — исходящее автора 'system' без гасящей метки
    очереди отправок; неушедшее (статус из NOT_DELIVERED_STATUSES, любого автора; ARCH-061 FR-29)
    ответом там не считает правило «ждёт ответа» (realReplyQuenchSql). Меняешь определение там —
    правь и здесь, и наоборот.

    Неушедшее: статус 'failed' или 'skipped' (_NOT_DELIVERED_STATUSES) — ответом не считается
    любого автора, как в правиле «ждёт ответа» фасада. Ответ в пути ('queued') ответом остаётся. Статуса нет (None) —
    судится только автор, как до FR-29.

    По автору правило короче: ночной расчёт метки очереди не читает. Поэтому не ответом считается
    ВСЯКОЕ исходящее с сырым автором 'system' — и фраза передачи, и фраза отказа после
    несостоявшегося действия, и переспрос номера. На экране переспрос номера отметку «ждёт ответа»
    гасит, здесь — нет: расхождение названо и принято в FR-22 (переспрос — не ответ команды).

    Судится СЫРОЙ автор, до _classify_responder: в общий разряд отвечающего 'system' там же
    попадают исходящие без автора (NULL) и ответы с телефона без пользователя — они ответами
    остаются, и это правило их не трогает.
    """
    if (status or "").strip() in _NOT_DELIVERED_STATUSES:
        return True
    return (sent_by_kind or "").strip() == "system"


def _fetch_messenger_events(sb_client: SupabaseClient, ph: str, company_id: int,
                            since_iso: str, until_iso: str) -> tuple:
    """
    Постраничная выборка b_comm_event в окне event_at ∈ [since, until].

    Возвращает (события, выборка_удалась). Признак успеха ОБЯЗАТЕЛЕН: раньше при
    сбое (нет колонки после релиза раньше патча, таймаут, 5xx PostgREST) функция
    отдавала пустой/частичный список молча, а вызывающий не мог отличить «сообщений
    не было» от «прочитать не смогли» — и записывал в витрины НУЛИ поверх реальных
    цифр. Обнулённые дни считаются посчитанными → самолечащееся окно к ним больше
    не возвращается: порча тихая и невосстановимая без ручного пересчёта.
    При выборка_удалась=False вызывающий обязан пропустить окно БЕЗ записи.

    Порядок чтения уникален: event_at, затем первичный ключ id (webhook_kinds блок 2.3а,
    ответ владельца 31). Одного event_at мало — у сообщений одной секунды он совпадает,
    и страницы .range() при равных значениях пропускают и повторяют строки (тот же
    изъян, что у чтения визитов, см. sb_fetch_all).
    """
    rows: List[dict] = []
    offset, PAGE = 0, 1000
    # status — для отсева неушедших исходящих (_outbound_is_not_reply, ARCH-061 FR-29);
    # id — для опознания ответа по подсказке Ами (_fetch_copilot_sent_event_ids, ARCH-068 FR-26).
    cols = ("id,channel_type,recipient_uid,direction,reply_required,"
            "sent_by_kind,sent_by_user_id,status,event_at,is_test,is_simulated,is_historical")
    while True:
        t0 = time.monotonic()
        try:
            resp = (sb_client.table("b_comm_event").select(cols)
                    .eq("company_id", company_id)
                    .gte("event_at", since_iso).lte("event_at", until_iso)
                    .order("event_at")
                    .order("id")               # PRIMARY KEY b_comm_event_pkey (id)
                    .range(offset, offset + PAGE - 1).execute())
        except Exception as e:
            err(ph, f"messenger events fetch offset={offset}: {e}")
            return (rows, False)           # выборка неполна — писать витрины НЕЛЬЗЯ
        ms = (time.monotonic() - t0) * 1000
        batch = resp.data or []
        sb_log(ph, "b_comm_event", f"SELECT msg [{offset}..{offset+len(batch)-1}]",
               len(batch), ms)
        rows.extend(batch)
        if len(batch) < PAGE:
            break
        offset += PAGE
    return (rows, True)


def _fetch_copilot_sent_event_ids(sb_client: SupabaseClient, ph: str, company_id: int,
                                  since_iso: str, until_iso: str) -> tuple:
    """
    Номера сообщений окна, отправленных по подсказке Ами без правки (ARCH-068 FR-26): черновик
    Ами со статусом 'sent' и ссылкой на отправленное сообщение (`sent_comm_event_id`). Отправка
    с правкой ставит ту же ссылку со статусом 'edited' — она ответ сотрудника и сюда не входит;
    исполненная карточка действия — 'sent' без ссылки, её отсекает условие на ссылку.

    Одно постраничное чтение на салон и окно: черновики, решённые от начала окна выборки событий
    до его конца с запасом MESSENGER_COPILOT_LINK_SLACK_SEC. Ссылку ставит только ручка отправки
    черновика (`markDraftSent`), сразу после записи сообщения, так что `resolved_at` черновика
    лежит рядом с `event_at` сообщения и не раньше него.

    Возвращает (номера, чтение_удалось). При чтение_удалось=False вызывающий обязан пропустить
    окно БЕЗ записи: иначе ответы по подсказке молча записались бы сотрудникам.
    """
    ids: set = set()
    until_dt = _parse_event_at(until_iso)
    upper_iso = ((until_dt + datetime.timedelta(seconds=MESSENGER_COPILOT_LINK_SLACK_SEC)).isoformat()
                 if until_dt else until_iso)
    offset, PAGE = 0, 1000
    while True:
        t0 = time.monotonic()
        try:
            resp = (sb_client.table("b_ami_copilot_draft").select("id,sent_comm_event_id")
                    .eq("company_id", company_id)
                    .eq("status", "sent")
                    .not_.is_("sent_comm_event_id", "null")
                    .gte("resolved_at", since_iso).lte("resolved_at", upper_iso)
                    .order("id")
                    .range(offset, offset + PAGE - 1).execute())
        except Exception as e:
            err(ph, f"copilot drafts fetch offset={offset}: {e}")
            return (ids, False)
        ms = (time.monotonic() - t0) * 1000
        batch = resp.data or []
        sb_log(ph, "b_ami_copilot_draft", f"SELECT sent [{offset}..{offset+len(batch)-1}]",
               len(batch), ms)
        for r in batch:
            ref = r.get("sent_comm_event_id")
            if ref is not None:
                ids.add(int(ref))
        if len(batch) < PAGE:
            break
        offset += PAGE
    return (ids, True)


# Мост версий ночного расчёта (ARCH-068 FR-28): поля витрины по отвечающим, которых может не быть.
_MESSENGER_NEW_FIELDS = ("replies_alone_count", "replies_by_hour")
# Пишутся ли они в этом прогоне: None — ещё не пробовали, True — легли, False — доступ к данным
# их не знает, строки идут без них до конца прогона (схема посреди прогона не меняется).
_MESSENGER_NEW_FIELDS_WRITABLE: Optional[bool] = None


def _upsert_messenger_responder(sb_client: SupabaseClient, ph: str, rows: list) -> int:
    """
    Запись витрины по отвечающим с мостом версий (ARCH-068 FR-28): строки пишутся с новыми
    полями; доступ к данным отказал именно из-за них — те же строки пишутся без них, как до FR-27,
    и до конца прогона новые поля больше не пробуются.

    Мост судит по отказу записи, а не по пробному чтению: чтение колонки доступ к данным передаёт
    базе как есть, а запись сверяет поля со своим кешем схемы. Поля есть в базе, а кеш их не знает
    (на самостоятельных базах разработки и стейджинга кеш не перечитывается сам после патча) — чтение
    проходит, запись отказывает; судя по чтению, расчёт уронил бы строки окна, уже снятые перед
    записью. Отказ по любой другой причине — ошибка, как у _agg_upsert.
    """
    global _MESSENGER_NEW_FIELDS_WRITABLE
    table, conflict = "b_agg_messenger_responder_daily", "company_id,day,responder_ref"

    def bare(rs: list) -> list:
        return [{k: v for k, v in r.items() if k not in _MESSENGER_NEW_FIELDS} for r in rs]

    if _MESSENGER_NEW_FIELDS_WRITABLE is False:
        return _agg_upsert(sb_client, ph, table, bare(rows), conflict)
    if not rows or DRY_RUN:
        return _agg_upsert(sb_client, ph, table, rows, conflict)
    t0 = time.monotonic()
    try:
        resp = sb_client.table(table).upsert(rows, on_conflict=conflict).execute()
    except Exception as e:
        msg = str(e)
        if not (any(f in msg for f in _MESSENGER_NEW_FIELDS)
                and ("42703" in msg or "PGRST204" in msg or "does not exist" in msg)):
            err(ph, f"agg upsert {table}: {e}")
            return 0
        _MESSENGER_NEW_FIELDS_WRITABLE = False
        warn(ph, "поля replies_alone_count / replies_by_hour не приняты доступом к данным (база без "
                 "патча 582 либо кеш схемы не перечитан) — строки по отвечающим пишутся без них; "
                 f"отказ: {msg[:300]}")
        return _agg_upsert(sb_client, ph, table, bare(rows), conflict)
    _MESSENGER_NEW_FIELDS_WRITABLE = True
    n = len(resp.data) if resp.data else len(rows)
    sb_log(ph, table, "UPSERT", n, (time.monotonic() - t0) * 1000)
    return n


def _messenger_first_event_day(sb_client: SupabaseClient, ph: str, company_id: int,
                               tz) -> Optional[datetime.date]:
    """
    Якорь самолечащегося окна: локальная дата самого раннего события переписки
    компании. MIN(event_at) → Index (Only) Scan Backward по
    (company_id, event_at DESC), ~0.08мс (EXPLAIN на DEV). None — событий нет
    (компанию пропускаем). ВАЖНО: по event_at, НЕ created_at (под created_at
    индекса нет — Seq Scan).
    """
    try:
        resp = (sb_client.table("b_comm_event").select("event_at")
                .eq("company_id", company_id)
                .order("event_at", desc=False)   # ASC + limit 1 = MIN (скан индекса назад)
                .limit(1).execute())
    except Exception as e:
        err(ph, f"anchor MIN(event_at): {e}")
        return None
    rows = resp.data or []
    if not rows:
        return None
    ts = _parse_event_at(rows[0].get("event_at"))
    if ts is None:
        return None
    return ts.astimezone(tz).date()


def _messenger_filled_days(sb_client: SupabaseClient, ph: str,
                           company_id: int) -> set:
    """
    Край витрины как точное множество уже посчитанных дней. Дневная витрина
    крошечная (одна строка на день, даже нулевой) → одна дешёвая выборка одной
    колонки. Множество (а не MIN/MAX/COUNT) ловит и дыры ВНУТРИ периода (простой
    ETL несколько ночей), а не только отставшую голову — нужно для чанкового
    бэкфилла (решение 1.2): он должен точно знать, какие дни ещё пусты.
    """
    days: set = set()
    try:
        resp = (sb_client.table("b_agg_messenger_daily").select("day")
                .eq("company_id", company_id).execute())
    except Exception as e:
        err(ph, f"frontier filled days: {e}")
        return days
    for r in (resp.data or []):
        raw = r.get("day")
        if not raw:
            continue
        try:
            days.add(datetime.date.fromisoformat(raw))
        except (ValueError, TypeError):
            continue
    return days


def _messenger_recompute_windows(first_day: datetime.date, yesterday: datetime.date,
                                 filled_days: set) -> List[tuple]:
    """
    Какие непрерывные окна локальных дней пересчитать этой ночью.

      • Хвост — ВСЕГДА: последние MESSENGER_RECOMPUTE_DAYS дней (окно сшивки
        [D,D+48ч] вызревает к ночи D+3, день финализируется на третий пересчёт).
      • Бэкфилл-чанк — до MESSENGER_BACKFILL_DAYS самых поздних ещё не посчитанных
        дней в [first_day..yesterday] ниже хвоста. Сверху вниз: свежая история
        наполняется первой. Чанк — ОДИН непрерывный сегмент (рвём на первой уже
        посчитанной дате), чтобы выборка событий осталась узкой.

    Окна не пересекаются (чанк строго ниже хвоста). При пустой/отстающей витрине
    голова догоняется за несколько ночей; в стабильном состоянии остаётся только
    хвост.
    """
    windows: List[tuple] = []
    if yesterday < first_day:
        return windows                      # переписка только сегодня — завершённых дней нет

    # 1) хвост — всегда
    tail_start = max(first_day, yesterday - datetime.timedelta(days=MESSENGER_RECOMPUTE_DAYS - 1))
    windows.append((tail_start, yesterday))

    # 2) бэкфилл-чанк: самые поздние пропущенные дни ниже хвоста, один непрерывный сегмент
    chunk_end = None
    d = tail_start - datetime.timedelta(days=1)
    while d >= first_day:
        if d not in filled_days:
            chunk_end = d
            break
        d -= datetime.timedelta(days=1)
    if chunk_end is not None:
        chunk_start = chunk_end
        taken = 1
        d = chunk_end - datetime.timedelta(days=1)
        while d >= first_day and taken < MESSENGER_BACKFILL_DAYS and d not in filled_days:
            chunk_start = d
            taken += 1
            d -= datetime.timedelta(days=1)
        windows.append((chunk_start, chunk_end))

    return windows


def _recompute_messenger_window(sb_client: SupabaseClient, ph: str, company_id: int,
                                tz, w_start: datetime.date, w_end: datetime.date) -> tuple:
    """
    Пересчёт обеих витрин Мессенджера для непрерывного окна локальных дней
    [w_start..w_end] (ARCH-034 «Алгоритм сшивки и нарезки суток»).

    Алгоритм сшивки:
      • Пара = входящее с вердиктом reply_required дня D → ПЕРВЫЙ последующий
        исходящий в том же диалоге (channel_type, recipient_uid) в окне [D, D+48ч];
        метрика атрибутируется к дню D входящего (не к дню ответа).
      • Сутки режутся в tz компании (не UTC) — day = локальная дата.

    Модель «ответа» (исполнительское решение, согласовано с типами ARCH):
      reply = один отвеченный вопрос. replies_count = «отвечено вопросов»
      (= questions_asked − questions_unanswered); responder = автор первого
      ответа. Σ replies_count по отвечающим = replies_count дня (I-16);
      latency_samples = латентности тех же пар (для медианы percentile_cont, I-8).

    Ответ по подсказке Ами без правки — отвечающий 'ami_copilot' (ARCH-068 FR-26): номера таких
    сообщений читаются одним запросом на окно (_fetch_copilot_sent_event_ids); чтение не удалось —
    окно пропускается целиком, как при сбое выборки событий.

    Два поля витрины по отвечающим (ARCH-068 FR-27) — в каждую строку, которую пишем, числами:
      • replies_alone_count — ответы с сырым автором 'ai', перед которыми за
        MESSENGER_ALONE_QUIET_MIN минут не было ни одного ушедшего исходящего салона
        ('admin' / 'operator_device', не исторического, не тестового, не симуляции) ни в одном
        разговоре салона. Выборка событий для этого начинается на окно тишины раньше окна дней;
      • replies_by_hour — 24 числа: ответы по местному часу салона в момент ответа (переход на
        летнее время ничего не пересчитывает — час берётся местный).
    Поля не приняты доступом к данным — строки пишутся без них (мост FR-28,
    _upsert_messenger_responder).

    Исключения (I-15): is_test / is_simulated / is_historical + broadcast. Этот же отбор
    по признакам события — отбор симуляции витрины (ARCH-068 И-8).
    Не ответ (ARCH-057 FR-22, ARCH-061 FR-29): исходящее с сырым автором 'system' и неушедшее
    исходящее (failed / skipped) — _outbound_is_not_reply.
    Выборка событий ограничена этим окном (+48ч на дозревание ответов), а не всей
    историей — поэтому бэкфилл-чанк остаётся дешёвым.
    Возвращает (вопросов, ответов, строк_daily, строк_responder).
    """
    target_days = [w_start + datetime.timedelta(days=k)
                   for k in range((w_end - w_start).days + 1)]
    target_day_set = set(target_days)

    # Окно выборки: с локальной полуночи w_start (в UTC) минус окно тишины (FR-27: исходящие
    # салона перед первыми ответами окна) до конца дозревания ответов на вопросы w_end (+48ч),
    # но не позже «сейчас». Вопросы раньше полуночи w_start не в окне дней и отсеиваются ниже.
    since_local = (datetime.datetime.combine(w_start, datetime.time(0, 0), tzinfo=tz)
                   - datetime.timedelta(minutes=MESSENGER_ALONE_QUIET_MIN))
    since_iso = since_local.astimezone(datetime.timezone.utc).isoformat()
    until_local = (datetime.datetime.combine(w_end, datetime.time(0, 0), tzinfo=tz)
                   + datetime.timedelta(days=1, seconds=MESSENGER_STITCH_WINDOW_SEC))
    until_dt = min(until_local.astimezone(datetime.timezone.utc),
                   datetime.datetime.now(datetime.timezone.utc))
    until_iso = until_dt.isoformat()

    events, fetch_ok = _fetch_messenger_events(sb_client, ph, company_id, since_iso, until_iso)
    if not fetch_ok:
        # Выборка не удалась (колонки нет / таймаут / 5xx). Пустой результат здесь НЕ
        # означает «сообщений не было» — записать нули значило бы стереть уже посчитанные
        # дни без возможности самолечения. Окно пропускаем целиком: витрина остаётся с
        # прежними цифрами, ошибка уже залогирована (err → _ERRORS → ненулевой exit).
        warn(ph, f"окно [{w_start}..{w_end}]: выборка событий не удалась — окно ПРОПУЩЕНО, витрины не тронуты")
        return (0, 0, 0, 0)
    copilot_ids, copilot_ok = _fetch_copilot_sent_event_ids(sb_client, ph, company_id, since_iso, until_iso)
    if not copilot_ok:
        # FR-26: без номеров ответов по подсказке они записались бы сотрудникам, а витрина
        # считала бы эти дни посчитанными. Окно пропускаем целиком, ошибка уже в журнале задания;
        # хвост пересчитается следующей ночью, пропущенные дни ниже хвоста догонит самотёк.
        warn(ph, f"окно [{w_start}..{w_end}]: чтение подсказок Ами не удалось — окно ПРОПУЩЕНО, витрины не тронуты")
        return (0, 0, 0, 0)
    info(ph, f"окно [{w_start}..{w_end}]: событий={len(events)} ответов_по_подсказке={len(copilot_ids)}")

    # ── Нормализация + отсев (I-15) + раскладка по диалогам ──────────────
    # dialogs[(channel, uid)] = {"questions": [(ts, local_day)], "answers": [(ts, ref, raw_kind)]}
    # salon_out — моменты ушедших исходящих салона во всех разговорах (FR-27, «пока никто не отвечал»).
    dialogs: Dict[tuple, Dict[str, list]] = {}
    salon_out: List[datetime.datetime] = []
    for ev in events:
        if ev.get("is_test") or ev.get("is_simulated") or ev.get("is_historical"):
            continue
        ts = _parse_event_at(ev.get("event_at"))
        if ts is None:
            continue
        raw_kind = (ev.get("sent_by_kind") or "").strip()
        if (ev.get("direction") == "outbound" and raw_kind in ("admin", "operator_device")
                and (ev.get("status") or "").strip() not in _NOT_DELIVERED_STATUSES):
            salon_out.append(ts)
        ch  = ev.get("channel_type")
        uid = ev.get("recipient_uid")
        if not ch or not uid:              # без ключа диалога не сшить (звонки/легаси)
            continue
        d = dialogs.setdefault((ch, uid), {"questions": [], "answers": []})
        direction = ev.get("direction")
        if direction == "inbound":
            # «Вопрос» = НЕИЗМЕНЯЕМЫЙ вердикт reply_required, не гаснущая отметка
            # needs_reply. needs_reply — оперативное состояние («висит без ответа»):
            # оно гаснет, когда оператор отвечает через Мессенджер, и вместе с красной
            # точкой стирает сам факт «клиент спросил» — из-за этого в отчёте «Команда»
            # оставались только ответы, прошедшие МИМО системы (серия
            # messenger_reply_metrics). reply_required выносится один раз при
            # классификации и больше не меняется.
            # NULL = вердикта нет (сообщения до 14.07.2026 + невосстановимые после
            # бэкфилла) — такое сообщение вопросом НЕ считаем, не догадываемся.
            if ev.get("reply_required") is True:
                d["questions"].append((ts, ts.astimezone(tz).date()))
        elif direction == "outbound":
            # FR-22: фраза системы первым ответом не берётся — вопрос остаётся без ответа
            # до настоящего. ARCH-061 FR-29: неушедшее исходящее (failed / skipped) — тоже.
            # Отсев по сырому автору и статусу, ДО классификации отвечающего.
            if _outbound_is_not_reply(ev.get("sent_by_kind"), ev.get("status")):
                continue
            ref = _classify_responder(ev.get("sent_by_kind"), ev.get("sent_by_user_id"),
                                      copilot_sent=ev.get("id") is not None
                                      and int(ev["id"]) in copilot_ids)
            if ref is None:                # broadcast — не ответ (I-15)
                continue
            d["answers"].append((ts, ref, raw_kind))

    salon_out.sort()
    quiet = datetime.timedelta(minutes=MESSENGER_ALONE_QUIET_MIN)

    def _salon_quiet_before(a_ts: datetime.datetime) -> bool:
        """FR-27: за окно тишины до ответа [a_ts − окно, a_ts) салон не отправил ни одного исходящего."""
        i = bisect.bisect_left(salon_out, a_ts - quiet)
        return i >= len(salon_out) or salon_out[i] >= a_ts

    # ── Сшивка пар + агрегация по дням ──────────────────────────────────
    daily: Dict[datetime.date, dict] = {
        d: {"asked": 0, "unanswered": 0, "replies": 0, "over": 0, "samples": []}
        for d in target_days
    }
    # (day, ref) -> {"replies": int, "samples": [int], "alone": int, "by_hour": [24 × int]}
    resp_acc: Dict[tuple, dict] = {}

    for _key, d in dialogs.items():
        answers = sorted(d["answers"], key=lambda a: a[0])
        for q_ts, q_day in d["questions"]:
            if q_day not in target_day_set:
                continue                    # вне окна пересчёта — не наш день
            bucket = daily[q_day]
            bucket["asked"] += 1
            limit = q_ts + datetime.timedelta(seconds=MESSENGER_STITCH_WINDOW_SEC)
            ans = None
            for a_ts, a_ref, a_kind in answers:
                if a_ts <= q_ts:
                    continue
                if a_ts > limit:
                    break                   # answers отсортированы — дальше только позже
                ans = (a_ts, a_ref, a_kind)
                break
            if ans is None:
                bucket["unanswered"] += 1
                continue
            a_ts, a_ref, a_kind = ans
            latency = max(0, int(round((a_ts - q_ts).total_seconds())))
            bucket["replies"] += 1
            bucket["samples"].append(latency)
            if latency > MESSENGER_REPLY_THRESHOLD_SEC:
                bucket["over"] += 1
            slot = resp_acc.setdefault((q_day, a_ref),
                                       {"replies": 0, "samples": [], "alone": 0, "by_hour": [0] * 24})
            slot["replies"] += 1
            slot["samples"].append(latency)
            slot["by_hour"][a_ts.astimezone(tz).hour] += 1
            if a_kind == "ai" and _salon_quiet_before(a_ts):
                slot["alone"] += 1

    # ── Строки витрин ────────────────────────────────────────────────────
    daily_rows = [{
        "company_id":             company_id,
        "day":                    day.isoformat(),
        "questions_asked":        b["asked"],
        "questions_unanswered":   b["unanswered"],
        "replies_count":          b["replies"],
        "replies_over_threshold": b["over"],
        "latency_samples":        b["samples"],
        "computed_at":            now_iso(),
    } for day, b in ((d, daily[d]) for d in target_days)]

    resp_rows = [{
        "company_id":          company_id,
        "day":                 day.isoformat(),
        "responder_ref":       ref,
        "replies_count":       v["replies"],
        "latency_samples":     v["samples"],
        "replies_alone_count": v["alone"],
        "replies_by_hour":     v["by_hour"],
        "computed_at":         now_iso(),
    } for (day, ref), v in resp_acc.items()]

    # Контроль инварианта I-16 перед записью: Σ responder.replies == daily.replies
    for day in target_days:
        s = sum(v["replies"] for (dd, _r), v in resp_acc.items() if dd == day)
        if s != daily[day]["replies"]:
            warn(ph, f"I-16 рассинхрон day={day}: Σresponder={s} != daily={daily[day]['replies']}")

    q_sum = sum(b["asked"] for b in daily.values())
    r_sum = sum(b["replies"] for b in daily.values())

    if DRY_RUN:
        dry_log(ph, f"SKIP окно [{w_start}..{w_end}] (daily={len(daily_rows)}, responder={len(resp_rows)})")
        return (q_sum, r_sum, len(daily_rows), len(resp_rows))

    # Переписываем окно: сначала чистим responder-строки этих дней (набор
    # отвечающих может сократиться — upsert не удаляет «осиротевшие»), затем
    # вставляем актуальные. daily — upsert по PK (одна строка на день).
    day_iso = [d.isoformat() for d in target_days]
    try:
        t0 = time.monotonic()
        sb_client.table("b_agg_messenger_responder_daily").delete() \
            .eq("company_id", company_id).in_("day", day_iso).execute()
        sb_log(ph, "b_agg_messenger_responder_daily", "DELETE tail", 0,
               (time.monotonic() - t0) * 1000)
    except Exception as e:
        err(ph, f"delete responder tail [{w_start}..{w_end}]: {e}")

    n_daily = _agg_upsert(sb_client, ph, "b_agg_messenger_daily",
                          daily_rows, "company_id,day")
    n_resp = _upsert_messenger_responder(sb_client, ph, resp_rows)
    return (q_sum, r_sum, n_daily, n_resp)


def calc_agg_messenger(sb_client: SupabaseClient, company_id: int) -> None:
    """
    ARCH-034: ночной расчёт двух посуточных витрин Мессенджера — оркестратор
    самолечащегося окна.

    Каждую ночь, на компанию, два дешёвых чтения определяют, что пересчитать:
      1. Якорь — MIN(event_at): локальная дата начала переписки (first_day).
      2. Край витрины — множество уже посчитанных дней.
    Отсюда строится список окон пересчёта (_messenger_recompute_windows):
    всегда хвост последних дней + один бэкфилл-чанк до MESSENGER_BACKFILL_DAYS
    самых поздних пропущенных дней. За несколько ночей витрина догоняет
    first_day; решение 3.1 (бэкфилл исключает historical) гарантирует, что
    органика никогда не предшествует установленному началу — голову не нужно
    перепроверять вечно.

    Сама сшивка/агрегация/запись — в _recompute_messenger_window (на окно).
    Изолирована try/except — сбой не роняет ночной расчёт прочих метрик.
    """
    ph = "agg_messenger"
    try:
        tz = _messenger_company_tz(sb_client, company_id)
        now_utc = datetime.datetime.now(datetime.timezone.utc)
        today_local = now_utc.astimezone(tz).date()
        yesterday = today_local - datetime.timedelta(days=1)

        first_day = _messenger_first_event_day(sb_client, ph, company_id, tz)
        if first_day is None:
            info(ph, "событий Мессенджера нет — витрины пропущены")
            return

        filled = _messenger_filled_days(sb_client, ph, company_id)
        windows = _messenger_recompute_windows(first_day, yesterday, filled)
        if not windows:
            info(ph, f"завершённых дней ещё нет (first_day={first_day} > вчера={yesterday})")
            return

        backfilling = len(windows) > 1
        info(ph, f"самолечение: окна={[(s.isoformat(), e.isoformat()) for s, e in windows]} "
                 f"first_day={first_day} посчитано_дней={len(filled)} "
                 f"режим={'бэкфилл+хвост' if backfilling else 'хвост'} tz={tz}")

        tot_q = tot_r = tot_daily = tot_resp = 0
        for w_start, w_end in windows:
            q, r, nd, nr = _recompute_messenger_window(
                sb_client, ph, company_id, tz, w_start, w_end)
            tot_q += q; tot_r += r; tot_daily += nd; tot_resp += nr

        ok(ph, f"Мессенджер: daily={tot_daily} responder={tot_resp}  "
               f"вопросов={tot_q} ответов={tot_r}  окон={len(windows)}")
    except Exception as e:
        err(ph, f"calc_agg_messenger: {e}")


# =============================================================================
# SYNC LOG — запись результатов в b_sync_log
# =============================================================================

def sync_log_update_progress(sb_client: SupabaseClient, sync_id: Optional[int],
                             phase: str, upserted: int, total: int) -> None:
    """Промежуточное обновление прогресса метрик."""
    if DRY_RUN or sync_id is None:
        return
    try:
        sb_client.table("b_sync_log").update({
            "records_upserted": upserted,
            "phase_stats": {
                "_current_phase": phase,
                "_total": total,
                "_upserted": upserted,
            },
        }).eq("sync_id", sync_id).execute()
    except Exception as e:
        warn("synclog", f"update_progress: {e}")


def sync_log_init(sb_client: SupabaseClient, company_id: int) -> Optional[int]:
    """Создаёт запись 'running' в b_sync_log перед расчётом метрик."""
    global _SYNC_LOG_ID
    if DRY_RUN:
        dry_log("synclog", "SKIP INSERT b_sync_log (dry_run)")
        return None
    try:
        row = {
            "company_id":   company_id,
            "sync_type":    "metrics",
            "started_at":   now_iso(),
            "status":       "running",
            "triggered_by": "github_actions" if GH_RUN_ID else "manual",
            "run_id":       GH_RUN_ID or None,
            "dry_run":      DRY_RUN,
        }
        resp = sb_client.table("b_sync_log").insert(row).execute()
        if resp.data:
            sid = resp.data[0]["sync_id"]
            _SYNC_LOG_ID = sid
            ok("synclog", f"b_sync_log: запись #{sid} создана (running)")
            return sid
    except Exception as e:
        warn("synclog", f"Не удалось создать запись в b_sync_log: {e}")
    return None


def log_digest(limit: int = 4000) -> Optional[str]:
    """Тексты ошибок, замечаний и уведомлений одной строкой — чтобы они были видны
    в админке, а не только в логах сборки GitHub Actions. Порядок — по убыванию
    серьёзности: у строки metrics нет отдельного писателя error_details, поэтому
    трассировка падения попадает в БД только отсюда. Форма зеркалит
    b_sync_altegio.log_digest — общего модуля у двух загрузчиков нет."""
    lines = ([f"[ERR]  {e.get('phase','–')}: {e.get('msg','')}"
              for e in _LOG if e.get("level") == "ERR"] +
             [f"[WARN] {e.get('phase','–')}: {e.get('msg','')}"
              for e in _LOG if e.get("level") == "WARN"] +
             [f"[NOTE] {e.get('phase','–')}: {e.get('msg','')}"
              for e in _LOG if e.get("level") == "NOTE"])
    if not lines:
        return None
    text = "\n".join(lines)
    if len(text) <= limit:
        return text
    kept = text[:limit].rsplit("\n", 1)[0]
    dropped = len(lines) - kept.count("\n") - 1
    return f"{kept}\n… ещё {dropped} строк(и) — полностью в логах прогона"


def sync_log_finish(sb_client: SupabaseClient, sync_id: Optional[int],
                    n_clients: int) -> None:
    """Обновляет запись b_sync_log финальным статусом."""
    if DRY_RUN or sync_id is None:
        return
    try:
        # Замечания (WARN) НЕ делают расчёт неуспешным — симметрично b_sync_altegio.py:
        # "partial" блокировал финализацию онбординга. Провал — только ошибка,
        # тексты замечаний копятся в error_details для админки.
        status = "failed" if _ERRORS > 0 else "success"
        sb_client.table("b_sync_log").update({
            "finished_at":      now_iso(),
            "status":           status,
            "records_upserted": n_clients,
            "errors_count":     _ERRORS,
            "warnings_count":   _WARNINGS,
            "error_details":    log_digest(),
        }).eq("sync_id", sync_id).execute()
        ok("synclog", f"b_sync_log #{sync_id} → {status}  clients={n_clients}")
    except Exception as e:
        warn("synclog", f"Не удалось обновить b_sync_log: {e}")


# =============================================================================
# MAIN
# =============================================================================

def _save_log(company_id: int, company_title: str,
              n_clients: int, elapsed: float = 0.0) -> None:
    """Пишет лог в b_calc_metrics_log_<company_id>.json."""
    path = f"b_calc_metrics_log_{company_id}.json"
    try:
        with open(path, "w", encoding="utf-8") as f:
            json.dump({
                "run_at":            now_iso(),
                "company_id":        company_id,
                "company_title":     company_title,
                "dry_run":           DRY_RUN,
                "clients_processed": n_clients,
                "errors":            _ERRORS,
                "warnings":          _WARNINGS,
                "elapsed_s":         round(elapsed, 1),
                "log":               _LOG,
            }, f, ensure_ascii=False, indent=2)
        print(f"\n  JSON-лог → {path}  ({len(_LOG)} событий)")
    except Exception as e:
        print(f"  Не удалось сохранить лог: {e}")


def _reset_counters() -> None:
    """Сбрасывает глобальные счётчики перед обработкой каждой компании."""
    global _ERRORS, _WARNINGS, _LOG, _SYNC_LOG_ID
    _ERRORS = _WARNINGS = 0
    _LOG = []
    _SYNC_LOG_ID = None


def _resolve_companies(sb_client: SupabaseClient) -> List[dict]:
    """
    Возвращает список компаний для обработки.
    CALC_COMPANIES="all"  → все записи из b_company
    CALC_COMPANIES="1,2"  → только company_id IN (1, 2)

    Тащим altegio_company_id, чтобы main() ветвился по редакции (ARCH-034 I-3):
    есть altegio_id (Pro) → полный расчёт метрик + витрины Мессенджера;
    нет altegio_id (Амиграм) → только витрины Мессенджера.
    Altegio-фильтр снят: Амиграм-компании больше не выпадают из ночного прохода.
    """
    try:
        query = sb_client.table("b_company").select("company_id,title,altegio_company_id")
        if CALC_COMPANIES.lower() != "all":
            ids = [int(x.strip()) for x in CALC_COMPANIES.split(",") if x.strip().isdigit()]
            if not ids:
                err("init", f"CALC_COMPANIES='{CALC_COMPANIES}' — не удалось разобрать ID компаний")
                return []
            query = query.in_("company_id", ids)
        resp = query.order("company_id").execute()
        return resp.data or []
    except Exception as e:
        err("init", f"Ошибка загрузки b_company: {e}")
        return []


@etl_debug_log.guarded
def main() -> None:
    t0_total = time.monotonic()
    hdr("b_calc_metrics  |  RFM / Churn / LTV  |  расчёт метрик")
    print(f"  Запуск         : {datetime.datetime.now().isoformat()}")
    print(f"  DRY RUN        : {DRY_RUN}")
    print(f"  CALC_COMPANIES : {CALC_COMPANIES}")

    # Выходы до первого салона: в журнал задания — код общего провала (закрытый список в
    # etl/etl_debug_log.py), текст причины остаётся в выводе и уходит писателю `etl`.
    missing = [n for n, v in [("SUPABASE_URL", SB_URL),
                               ("SUPABASE_KEY", SB_KEY)] if not v]
    if missing:
        for m in missing:
            err("init", f"{m} — не задан")
        etl_debug_log.fail("no_db_keys")
        sys.exit(1)

    # Адрес базы не пишется и в отладочный журнал: в тихом режиме его место — «задан»
    ok("init", "SUPABASE_URL задан" if etl_debug_log.is_quiet() else f"SUPABASE_URL = {SB_URL[:35]}***")

    try:
        sb_client = create_client(SB_URL, SB_KEY)
        etl_debug_log.attach_client(sb_client)    # ход работы — в b_debug_log (только при ETL_QUIET=1)
        sb_client.table("b_company").select("company_id").limit(1).execute()
        ok("init", "Supabase — соединение установлено")
    except Exception as e:
        err("init", f"Не удалось подключиться к Supabase: {e}")
        etl_debug_log.fail("db_unreachable")
        sys.exit(1)

    companies = _resolve_companies(sb_client)
    if not companies:
        err("init", "Нет компаний для обработки — проверьте b_company и CALC_COMPANIES")
        etl_debug_log.fail("no_companies")
        sys.exit(1)

    info("init", f"Компаний для обработки: {len(companies)}")
    for c in companies:
        info("init", f"  · company_id={c['company_id']}  {c.get('title','?')}")

    # ── Цикл по компаниям ─────────────────────────────────────────────────────
    total_errors = 0
    results: List[dict] = []
    # Общие снимки (долг 23T). Заказ названных салонов: пересборка у каждого салона сразу после
    # расчёта, до записи его успеха, — по строке успеха доводка подключения признаёт салон готовым,
    # и список клиентов к этому моменту уже должен быть собран. Полный проход: один раз после
    # цикла. Флаг встаёт, когда расчёт метрик хотя бы одного салона с Altegio вернулся без
    # исключения. Разбор названных — тот же, что в _resolve_companies.
    named_order = CALC_COMPANIES.lower() != "all"
    metrics_done = False

    for c in companies:
        company_id    = c["company_id"]
        company_title = c.get("title", "?")
        has_altegio   = c.get("altegio_company_id") is not None
        edition       = "Pro" if has_altegio else "Амиграм"
        etl_debug_log.set_company(company_id)    # номер салона в каждой строке отладочного журнала

        _reset_counters()
        t0 = time.monotonic()

        print(f"\n{'╔'+'═'*(W-2)+'╗'}")
        print(f"  КОМПАНИЯ: {company_title}  (id={company_id})  [{edition}]")
        print(f"{'╚'+'═'*(W-2)+'╝'}")

        n_clients = 0
        sync_id = sync_log_init(sb_client, company_id)
        try:
            # Pro (есть altegio_id) — полный расчёт метрик из данных Altegio.
            # Амиграм (нет altegio_id) — данных Altegio нет, метрики пропускаем.
            # Сбой расчёта метрик изолируем отдельным try, чтобы он не подавил
            # витрины Мессенджера ниже (ARCH-034 I-3: Мессенджер считаем для
            # всех редакций, независимо от состояния метрик Altegio).
            if has_altegio:
                try:
                    n_clients = calc_metrics(sb_client, company_id)
                    metrics_done = True
                    if named_order:
                        log_phase(11, "Обновление материализованных вьюх")
                        _refresh_materialized_views(sb_client, "mv")
                except Exception as e:
                    err("main", f"Расчёт метрик: {e}")
                    err("main", traceback.format_exc())
            # Витрины Мессенджера — обе редакции, один раз на уровне цикла
            # (ARCH-034 I-13: один ночной механизм). Вынесено из calc_metrics —
            # побочно чинит пропуск витрин у Pro без визитов (там ранний
            # return 0). Внутри блока до sync_log_finish → ошибки витрин
            # попадают в b_sync_log компании. Функция изолирована своей
            # try/except, ночной проход не уронит.
            calc_agg_messenger(sb_client, company_id)
        except KeyboardInterrupt:
            # err, не warn: с тех пор как замечания перестали влиять на итог прогона,
            # warn здесь дал бы status='success' на недосчитанных метриках — и гейт
            # финализации онбординга (ensureMetricsReady) закрыл бы салон на
            # половине витрин. Отмена workflow в GitHub Actions идёт этим же путём.
            err("main", "Прервано вручную")
            break
        except Exception as e:
            err("main", f"Неожиданная ошибка: {e}")
            err("main", traceback.format_exc())
        finally:
            sync_log_finish(sb_client, sync_id, n_clients)

        elapsed = time.monotonic() - t0
        total_errors += _ERRORS

        print(f"\n{'═'*W}")
        print(f"  {company_title:<30} clients={n_clients}  "
              f"errors={_ERRORS}  time={elapsed:.1f}s")
        status = "❌ ERRORS" if _ERRORS else ("🔵 DRY RUN" if DRY_RUN else "✅ SUCCESS")
        print(f"  Статус: {status}")
        print(f"{'═'*W}")

        _save_log(company_id, company_title, n_clients, elapsed)
        results.append({
            "company_id":    company_id,
            "title":         company_title,
            "clients":       n_clients,
            "errors":        _ERRORS,
            "elapsed_s":     round(elapsed, 1),
        })

    # ── Общие снимки — один раз после всех салонов ────────────────────────────
    # Только полный проход: у заказа названных салонов пересборка уже стоит у каждого салона.
    # Прерывание цикла не мешает: досчитанные салоны уже записаны успехом, и без пересборки
    # снимок для них остался бы старым до следующей ночи. Сбой пересборки — предупреждение
    # внутри функции, на код возврата не влияет.
    mv_state = None    # исход общей пересборки для скелета: True, False либо None — не шла
    if metrics_done and not named_order:
        log_phase(11, "Обновление материализованных вьюх (один раз за проход)")
        mv_state = _refresh_materialized_views(sb_client, "mv")

    # ── Итоговая сводка ───────────────────────────────────────────────────────
    etl_debug_log.set_company(None)
    total_elapsed = time.monotonic() - t0_total
    print(f"\n{'═'*W}")
    print(f"  ИТОГО  компаний={len(results)}  "
          f"общее_время={total_elapsed:.1f}s")
    for r in results:
        icon = "❌" if r["errors"] else ("🔵" if DRY_RUN else "✅")
        print(f"  {icon}  {r['title']:<30} clients={r['clients']}  "
              f"errors={r['errors']}  {r['elapsed_s']:.1f}s")
    print(f"{'═'*W}")

    # Скелет — единственное, что тихий режим оставляет в журнале задания, кроме кода провала.
    # Ошибок — число салонов с ошибками; код возврата считается как раньше.
    failed_salons = sum(1 for r in results if r["errors"])
    etl_debug_log.skeleton_calc(len(companies), len(results) - failed_salons, failed_salons,
                                total_elapsed, mv_state)

    sys.exit(1 if (total_errors and not DRY_RUN) else 0)


if __name__ == "__main__":
    main()

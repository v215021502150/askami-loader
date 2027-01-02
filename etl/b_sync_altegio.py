#!/usr/bin/env python3
"""
b_sync_altegio.py  |  Altegio → Supabase ETL  |  v5.1 (SaaS, two-mode)
=============================================================================
v5.1 — Two-mode ETL:
  [1] SYNC_MODE=fast  — горячие данные (клиенты/визиты/транзакции) + orphan detection.
      Справочники грузятся лениво — только если обнаружены новые FK-ID.
      Клиенты через GET /clients/{api.cid} с changed_after (ISO datetime timestamp).
  [2] SYNC_MODE=full  — все 15 фаз (ночной режим, как раньше).
      Оптимизации: ранний выход reviews. Schedule синхронизируется на
      SCHEDULE_DAYS_HISTORY дней назад + DAYS_AHEAD вперёд (default 30+60).
  [3] GET /clients/{api.cid} с changed_after для инкрементальных запросов.
      POST /clients/search НЕ поддерживает changed_after (игнорирует параметр).

v5.0:
  [1] b_visit_service / b_visit_goods — DELETE + INSERT (нет UNIQUE).
  [2] SYNC_CLEAR_TABLES=1 — полная перезапись данных компании.
  [3] Лог-файл: b_sync_altegio_log.json
  [4] company_id резолвится из b_company по altegio_company_id.
  [5] b_sync_log пишется через service_role — RLS не мешает.

Обязательные переменные окружения:
  ALTEGIO_PARTNER_TOKEN
  ALTEGIO_USER_TOKEN
  ALTEGIO_ID              altegio_company_id (число)
  SUPABASE_URL
  SUPABASE_KEY            ВСЕГДА service_role key

Опциональные:
  ALTEGIO_BASE_URL        (default: https://api.alteg.io/api/v1)
  SYNC_DATE_FROM          YYYY-MM-DD (default: авто из b_sync_log)
  SYNC_DATE_TO            YYYY-MM-DD (default: сегодня)
  SYNC_PAGE_SIZE          (default: 100; жёстко зажат потолком PAGE_SIZE_CAP=100)
  SYNC_TX_PAGE_SIZE       размер страницы ТОЛЬКО для транзакций
                          (default: 2000; зажат потолком TX_PAGE_SIZE_CAP=5000)
  SYNC_MAX_PAGES          (default: 500)
  SYNC_DRY_RUN            1 = только читаем API, в Supabase не пишем
  SYNC_INCREMENTAL        1 = пропускать неизменённые записи (default: 1)
  SYNC_DAYS_AHEAD         дней вперёд для будущих записей (default: 60)
  SYNC_CLEAR_TABLES       1 = удалить данные компании перед загрузкой
                          (в задании GitHub Actions — отказ до первого обращения к базе)
  API_TIMEOUT             сек (default: 20)
  API_RETRY_MAX           попыток (default: 3)
  API_PAUSE_SEC           шаг паузы между обращениями к Altegio, сек (default: 0.4)
  SYNC_MODE               fast | full (default: full)
  SYNC_ORDER_KIND         цель заказа: initial | planned_full | manual_full | fast | metrics
                          (default: по режиму — full → planned_full, fast → fast);
                          initial принимается только в полном режиме, при одном номере
                          в SYNC_COMPANIES и заданном SYNC_DATE_FROM — иначе по режиму
  SYNC_PART               часть прогона «k/N» (default: 1/1 — все салоны); часть k из N берёт
                          салоны, у которых company_id % N == k - 1; применяется к отобранному
                          списку всегда (и при SYNC_COMPANIES=all, и при названных салонах);
                          неверное значение — выход 1 до первого салона; пустая часть — выход 0
  ETL_QUIET               1 = тихий режим (серия loader_public, блок 1.2): в журнал задания идут
                          только итоговая строка и код общего провала, ход работы — в отладочный
                          журнал b_debug_log службой etl; иное значение — подробный вывод, как раньше
                          (устройство — etl/etl_debug_log.py; ставится только в заданиях загрузчика)
=============================================================================
"""

import os, re, sys, time, json, datetime, traceback, math, html

# Писатель `etl` и тихий режим (etl/etl_debug_log.py). Подключается ПЕРВЫМ, до requests и supabase:
# при ETL_QUIET=1 здесь же подменяются sys.stdout и sys.stderr, и предупреждения пакетов при
# импорте уходят в отладочный журнал, а не в журнал задания. Путь к модулю — от файла программы:
# пробы грузят её как модуль из любой рабочей папки.
_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)
import etl_debug_log
etl_debug_log.install("sync")

from typing import List, Dict, Optional, Tuple, Any

_missing = []
try:    import requests
except: _missing.append("requests")
try:    from supabase import create_client, Client as SupabaseClient
except: _missing.append("supabase")

if _missing:
    print(f"FATAL: не установлены пакеты: {', '.join(_missing)}")
    etl_debug_log.fail("no_packages")
    sys.exit(1)

# =============================================================================
# CONFIG
# =============================================================================

BASE_URL      = os.getenv("ALTEGIO_BASE_URL", "https://api.alteg.io/api/v1").strip().rstrip("/")
# P_TOKEN / U_TOKEN / CID — устаревший single-company режим (через env).
# В multi-company режиме токены читаются из b_company.altegio_partner/user_token.
P_TOKEN       = os.getenv("ALTEGIO_PARTNER_TOKEN", "").strip()
U_TOKEN       = os.getenv("ALTEGIO_USER_TOKEN",    "").strip()
CID           = os.getenv("ALTEGIO_ID",            "").strip()
SB_URL        = os.getenv("SUPABASE_URL",          "").strip()
SB_KEY        = os.getenv("SUPABASE_KEY",          "").strip()
TIMEOUT       = int(os.getenv("API_TIMEOUT",       "20"))
RETRY_MAX     = int(os.getenv("API_RETRY_MAX",     "3"))
# Шаг паузы между обращениями к Altegio, секунды — кран скорости (ARCH-053, FR-16).
# Задаётся окружением задания площадки, чтобы замедлиться можно было без выпуска;
# умолчание живёт здесь. Пустая переменная — умолчание молча: задание передаёт
# переменную репозитория всегда, и пока её не завели, сюда приходит пустая строка.
# Негодное значение (не число, ноль, отрицательное, бесконечность) — тоже умолчание,
# но с замечанием в журнале прогона (см. _warn_bad_env).
API_PAUSE_DEFAULT    = 0.4
_API_PAUSE_REQUESTED = os.getenv("API_PAUSE_SEC", "").strip()

def _resolve_api_pause(raw):
    """Возвращает (шаг паузы, признак негодного значения)."""
    if not raw:
        return API_PAUSE_DEFAULT, False
    try:
        value = float(raw)
    except ValueError:
        return API_PAUSE_DEFAULT, True
    if not math.isfinite(value) or value <= 0:
        return API_PAUSE_DEFAULT, True
    return value, False

API_PAUSE, _API_PAUSE_BAD = _resolve_api_pause(_API_PAUSE_REQUESTED)
# Запрошенный снаружи общий размер страницы. В работу идёт не он, а зажатое
# потолком значение PAGE_SIZE ниже: расхождение печатается замечанием в main().
_PAGE_SIZE_REQUESTED = int(os.getenv("SYNC_PAGE_SIZE", "100"))
# ЖЁСТКИЙ ПОТОЛОК общего размера страницы. Altegio при большом count молча урезает
# выдачу — без ошибки, без признака обрезки. Короткая страница читается как
# «последняя» → выгрузка признаётся полной → сверка-по-отсутствию помечает
# недополученные записи удалёнными. Цена измерена живой пробой 2026-08-30
# (на одном из наших салонов), место излома у каждой ручки своё:
#   GET /goods   (всего 104):  count=100 → 100; count=150 / 200 / 250 / 300 → 25
#   GET /clients (всего 2458): count=200 → 200; count=300 → 300; count=350 / 400 → 20
# Товары при count=150 отдали бы 25 записей вместо 104, и сверка погасила бы
# остальные 79 как «исчезнувшие»: у товаров total_key=None (meta приходит пустым
# массивом), и сверка с meta-итогом их не прикрывает.
# 100 — единственное значение, на котором штатно работают обе ручки (товары ломаются
# между 100 и 150, клиенты между 300 и 350), поэтому оно и стоит потолком. Полный
# обход /clients при count=100: 25 страниц, 2458 уникальных, ноль повторов, сверка
# с meta-итогом сходится.
# Потолок нужен именно машинный: SYNC_PAGE_SIZE задаётся руками при запуске обмена —
# у рабочего процесса .github/workflows/b_sync_altegio.yml есть поле ввода page_size.
PAGE_SIZE_CAP = 100
PAGE_SIZE     = min(_PAGE_SIZE_REQUESTED, PAGE_SIZE_CAP)
# Размер страницы ТОЛЬКО для транзакций (phase9). Отдельный от общего PAGE_SIZE
# намеренно и общим потолком PAGE_SIZE_CAP НЕ зажимается: у GET /transactions своя
# ручка, молчаливой обрезки у неё живой пробой не найдено ни при каком размере
# до 5000 — ради этого отдельная настройка и заводилась. Свой потолок у неё
# всё-таки есть (TX_PAGE_SIZE_CAP ниже) — по той же причине, что и у общего.
# Живая проба 2026-08-30 (один из наших салонов) по окну, которое реально тянет выгрузка, —
# 60 дней (TX_LOOKBACK_DAYS), в нём 815 транзакций: count=500 → ровно 500 (страница
# полная, листание продолжается); count=1000 / 2000 / 5000 → 815, и это сходится
# с эталоном, собранным нарезкой окна по декадам. Прежняя проба того же дня шла по
# одному августу (377 транзакций): count=100 отдавал 376, count=500 — 377.
# Почему 2000: на объёмах того салона в день той пробы окно умещалось в страницу
# (815 из 2000). Обещанием «одна страница снимает листание» это не является
# и являться не может: у салона крупнее окно в страницу не поместится. Тогда оно
# режется по датам до кусков, каждый из которых приходит одной короткой страницей,
# и сверка-по-отсутствию идёт по ним (ARCH-056 FR-10 — FR-12, _tx_fetch_window).
# Листанием догружается только день, который один не помещается в страницу, —
# и такой день в сверке не участвует (ARCH-056 FR-14).
_TX_PAGE_SIZE_REQUESTED = int(os.getenv("SYNC_TX_PAGE_SIZE", "2000"))
# ПОТОЛОК размера страницы транзакций. Заведён по той же угрозе, что и общий:
# при count, на котором ручка молча урежет выдачу, первая страница куска придёт
# короткой → обход примет кусок за полученный полно (ARCH-056 FR-11) →
# сверка-по-отсутствию пойдёт по обрезанному списку и погасит живые платежи.
# 5000 — ГРАНИЦА ПРОВЕРЕННОГО, А НЕ ГРАНИЦА ВОЗМОЖНОГО. Живая проба 2026-08-30
# (один из наших салонов) показала: при count=1000 / 2000 / 5000 ручка отдаёт все 815 записей
# окна, то есть до 5000 обрезки не найдено. Но проверено это НА ОБЪЁМЕ 815 записей —
# что ручка сделает, когда записей окажется больше 5000, не проверял никто. Поэтому
# потолок стоит там, докуда дошла проба, и доказанным пределом ручки не является.
TX_PAGE_SIZE_CAP = 5000
TX_PAGE_SIZE     = min(_TX_PAGE_SIZE_REQUESTED, TX_PAGE_SIZE_CAP)
# Предел времени ОТКАЗОВ кассы на один салон, секунд: складывается только время запросов,
# не ответивших после штатных повторов. Исчерпан — деление окна прекращается, выгрузка кассы
# салона завершается ошибкой. Стартовое значение — без замера (ARCH-056, риск 3).
# Один исчерпанный запрос стоит до 110 секунд (четыре обращения по TIMEOUT и паузы между
# ними) — это цена тайм-аута. При тайм-аутах и 180 предел срабатывает после второго
# отказа подряд: по сути это «два отказа на салон, считая переспрос». Меняя константу
# либо TIMEOUT и RETRY_MAX, помнить об этом (план серии salon_numbers, замечание R3-04).
TX_SALON_FAIL_BUDGET_SEC = 180
MAX_PAGES     = int(os.getenv("SYNC_MAX_PAGES",    "500"))
DRY_RUN       = os.getenv("SYNC_DRY_RUN",         "0") == "1"
INCREMENTAL   = os.getenv("SYNC_INCREMENTAL",     "1") == "1"
DAYS_AHEAD    = int(os.getenv("SYNC_DAYS_AHEAD",  "60"))
# Глубина ночного прохода удалённых записей прошедших дней: окно — от этого числа дней назад
# по вчерашний день по дате машины (ARCH-056 FR-18, FR-22). Общая для всех салонов.
DELETED_PAST_DAYS = 60
CLEAR_TABLES  = os.getenv("SYNC_CLEAR_TABLES",    "0") == "1"
GH_RUN_ID     = os.getenv("GITHUB_RUN_ID",        "")
IN_GITHUB_ACTIONS = os.getenv("GITHUB_ACTIONS", "").strip().lower() == "true"
# Дней истории расписания (в каждую сторону от DATE_FROM)
SCHEDULE_DAYS_HISTORY = int(os.getenv("SYNC_SCHEDULE_DAYS_HISTORY", "30"))
# Самовосстанавливающаяся догрузка истории расписания (только в ночном full-режиме).
# Срабатывает один раз на компанию: если MIN(visit_date) < MIN(schedule_date),
# догружает расписание от самого раннего визита до начала окна phase14.
# После догрузки следующие ночи видят, что дырки нет, и пропускают фазу (ноль API-запросов).
SCHEDULE_HISTORY_BACKFILL_ENABLED = True
# Максимальная глубина догрузки истории расписания — контракт первичного импорта (3 года)
SCHEDULE_HISTORY_MAX_DAYS = 365 * 3
# Lookback-окно для транзакций — транзакции могут создаваться/переоформляться в Altegio
# задним числом (админ правит наличный платёж за прошлый визит). Окно задаёт глубину
# перевыкачки + сверки-по-отсутствию: правки в этом диапазоне догоняются и гасятся,
# старше — зависают у нас навсегда (молчаливый избыток выручки прошлых месяцев).
# Поднято 30→60 (2026-06-25): у одного из наших салонов правки наличных доходили до ~38 дней назад,
# а майский избыток (+~384) сидел вне 30-дневного окна. Остаточный класс (правки старше
# 60 дней) окном не закрыть — для него нужна редкая полная реконсиляция (пока не реализована).
TX_LOOKBACK_DAYS = int(os.getenv("SYNC_TX_LOOKBACK_DAYS", "60"))
# per-client лояльность — N запросов на каждого клиента, включать явно
CLIENT_LOYALTY = os.getenv("SYNC_CLIENT_LOYALTY", "0") == "1"
# Режим ETL: fast = только горячие данные + orphan detection, full = все 15 фаз
SYNC_MODE = os.getenv("SYNC_MODE", "full").strip().lower()  # fast | full
# Цель заказа загрузки (ARCH-053, FR-10а) — пишется в b_sync_log.order_kind при создании
# строки журнала. Проверки значений в базе нет намеренно: закрытый список держит этот
# писатель. Слово из списка пишется как есть (у 'initial' своя проверка ниже).
# Пусто (прогон по расписанию, заказ старого приложения, ручное полное задание)
# либо незнакомое слово — цель ставится по режиму
# работы, и первичной ('initial') такая строка не становится никогда: потеря пометки
# даёт лишнюю загрузку, а не ложное «загружено». Регистр не выравнивается намеренно:
# площадка сравнивает вход с 'initial' буквально, выбирая очередь, и строка, ушедшая
# в общую очередь, не должна лечь в журнал первичной.
ORDER_KINDS = ("initial", "planned_full", "manual_full", "fast", "metrics")
_ORDER_KIND_REQUESTED = os.getenv("SYNC_ORDER_KIND", "").strip()
_ORDER_KIND_BY_MODE   = "fast" if SYNC_MODE == "fast" else "planned_full"
# Multi-company: "all" или "1,2,3" — фильтр company_id из b_company
SYNC_COMPANIES = os.getenv("SYNC_COMPANIES", "all").strip()
# Часть прогона «k/N» (серия loader_public, блок 1.1): полная загрузка всех салонов идёт N
# параллельными частями, часть k берёт салоны с company_id % N == k - 1. Пусто — «1/1».
SYNC_PART = os.getenv("SYNC_PART", "").strip()

def _parse_sync_part(raw):
    """Разбирает SYNC_PART «k/N» в пару целых (k, N); пусто — (1, 1).

    Верно только «k/N» из двух десятичных целых, где N >= 1 и 1 <= k <= N. Всё прочее
    (не число, нуль, k вне 1..N, лишние части, знак) — ValueError с понятным текстом:
    main() по нему останавливает прогон до первого салона."""
    text = (raw or "").strip()
    if not text:
        return 1, 1
    parts = [p.strip() for p in text.split("/")]
    if len(parts) != 2:
        raise ValueError(f"SYNC_PART={raw!r} — ожидается «k/N» из двух частей")
    if not all(re.fullmatch(r"[0-9]+", p) for p in parts):
        raise ValueError(f"SYNC_PART={raw!r} — k и N должны быть целыми числами без знака")
    k, n = int(parts[0]), int(parts[1])
    if n < 1:
        raise ValueError(f"SYNC_PART={raw!r} — N должно быть не меньше 1")
    if not 1 <= k <= n:
        raise ValueError(f"SYNC_PART={raw!r} — k должно быть в пределах от 1 до N")
    return k, n

DATE_TO       = os.getenv("SYNC_DATE_TO",  "")
DATE_FROM     = os.getenv("SYNC_DATE_FROM","")

def _initial_order_refusal():
    """Почему прогон с целью 'initial' не похож на заказ первичной; None — похож.

    Лишняя пометка опаснее потерянной: строка 'initial' со статусом success читается
    приложением как «первичная загрузка выполнена», и салон проходит дальше без данных.
    Поэтому одного слова на входе мало. Настоящий заказ первичной всегда называет один
    салон и начало срока (служба заказа приложения) и идёт полным режимом; прогон, где
    салон не назван, назван не один или начало срока вычислил сам загрузчик, первичной
    не является, что бы ни стояло во входе цели. Признак — «названо», а не «широко»:
    ширина срока есть след заказа, а не его цель, и порога по ней здесь нет намеренно.
    Читается окружение, как оно пришло: DATE_FROM позже перезаписывается расчётом."""
    if SYNC_MODE == "fast":
        return "режим быстрый"
    tokens = [x.strip() for x in SYNC_COMPANIES.split(",") if x.strip()]
    if len(tokens) != 1 or not tokens[0].isdigit():
        return f"отбор салонов не один номер (SYNC_COMPANIES={SYNC_COMPANIES!r})"
    if not DATE_FROM.strip():
        return "начало срока не названо (SYNC_DATE_FROM пуст)"
    return None

_INITIAL_ORDER_REFUSAL = (_initial_order_refusal()
                          if _ORDER_KIND_REQUESTED == "initial" else None)
ORDER_KIND = (_ORDER_KIND_REQUESTED
              if _ORDER_KIND_REQUESTED in ORDER_KINDS and not _INITIAL_ORDER_REFUSAL
              else _ORDER_KIND_BY_MODE)

SB_BATCH = 500

# Строки, которые база не принимает по содержимому (переполнение числа, негодная дата, пусто
# в обязательном поле), — откладываются, а не губят пачку и весь прогон (случай одного из салонов
# 2026-11-29: одна складская операция с суммой больше триллиона отвергла две пачки по 500, и
# первичная загрузка салона упала). Пороги — доля строк одного вызова записи (у вызова из двух
# строк и больше откладывается хотя бы одна), потолок строк на вызов и потолок на весь прогон
# салона: отвергнуто больше — это уже не опечатка в данных салона, а поломка, прогон падает,
# как прежде, и дальше пачки пишутся без дробления (дробление дорого: до ~18 запросов на
# отложенную строку, потолки держат его в минутах, а не в часах). Вызов из одной строки
# (карточка салона) отложить нельзя — её отказ остаётся ошибкой прогона.
REJECT_MAX_SHARE    = float(os.getenv("SYNC_REJECT_MAX_SHARE", "0.1"))
REJECT_MAX_ROWS     = int(os.getenv("SYNC_REJECT_MAX_ROWS", "20"))
REJECT_MAX_ROWS_RUN = int(os.getenv("SYNC_REJECT_MAX_ROWS_RUN", "50"))
_REJECTED_RUN = 0          # отложено строк за прогон салона (сбрасывается _reset_state)
_ISOLATE_OFF  = False      # потолок прогона пробит — дальше без дробления

# Редакции продукта, работающие без Altegio: обмена у них нет по построению,
# в отбор компаний такие салоны не попадают (см. _drop_editions_without_altegio).
# Значения — из b_company_ext.edition (shared/editions/types.ts).
# ВНИМАНИЕ: CHECK b_company_ext_edition_check допускает ещё 'lite' (резерв, в коде
# сегодня не используется). При вводе редакции lite решить, входит ли она сюда.
EDITIONS_WITHOUT_ALTEGIO = {"amigram"}
_SKIPPED_BY_EDITION = 0
# Салоны витрины, снявшие приложение, — вне отбора (см. _drop_app_disconnected).
_SKIPPED_APP_DISCONNECTED = 0

_SYNC_LOG_ID:  Optional[int] = None
_LAST_SYNC_AT: Optional[str] = None
_PHASE_GROUPS: Dict[str, Dict[str, Any]] = {}
_LOG:    List[Dict] = []
_ERRORS   = 0
_WARNINGS = 0
W = 74

_CURRENT_GROUP: Optional[str] = None
_PROGRESS_SB = None
_PROGRESS_LAST_T: float = 0.0
_PROGRESS_THROTTLE = 2.0
_GROUP_UPSERTED: int = 0

# =============================================================================
# CURRENCY helpers  (серия data_altegio, блок 4; карточка N49)
# =============================================================================
# Altegio о салоне шлёт только знак валюты (`currency_short_title`, «€»), кода не шлёт (проба
# блока 4, `doc/series-debrief/data_altegio.md`). Знак или написание из таблицы переводится здесь в код
# ISO. Общий («$») и незнакомый знак кладётся в `b_company.currency` как есть, первыми тремя знаками,
# пустой — пусто: кодом это не считается, суммы идут без валюты. Код такому салону ставит доводка
# подключения по стране салона (`server/services/tenant-finalization.ts`, правило —
# `shared/utils/country-currency.ts`; решение владельца 11 от 2026-12-13), страны нет — суперадмин рукой.
# Выгрузка валюту по стране не выбирает: страну из текста узнаёт код продукта, второй таблицы стран нет.
# Таблицу знаков выгрузка не хранит: хозяин правила — `shared/utils/currency.ts`, таблица — общий файл
# `shared/currency-signs.json` (`sign_to_code`); путь считается от файла самого скрипта, как у правила
# риска ухода в `etl/b_calc_metrics.py`. Копии таблицы здесь нет.
CURRENCY_SIGNS_PATH = os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "..", "shared", "currency-signs.json"
)

def _read_currency_file(path: str) -> Any:
    """Читает общий файл знаков; нет файла или он не читается — FATAL и выход (как у правила риска)."""
    try:
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)
    except FileNotFoundError:
        print(f"FATAL: нет общего файла знаков валюты: {path}")
        etl_debug_log.fail("no_shared_file")
        sys.exit(1)
    except (OSError, ValueError) as e:
        print(f"FATAL: общий файл знаков валюты не читается ({path}): {e}")
        etl_debug_log.fail("no_shared_file")
        sys.exit(1)

def _load_currency_sign_table(path: str) -> Dict[str, str]:
    """Таблица `sign_to_code` общего файла знаков; любой изъян — FATAL и выход."""
    raw = _read_currency_file(path)
    table = raw.get("sign_to_code") if isinstance(raw, dict) else None
    if not isinstance(table, dict) or not table or not all(
        isinstance(k, str) and isinstance(v, str) for k, v in table.items()
    ):
        print(f"FATAL: в общем файле знаков валюты ({path}) нет таблицы sign_to_code")
        etl_debug_log.fail("no_shared_file")
        sys.exit(1)
    return dict(table)

def _load_iso_currency_codes(path: str) -> frozenset:
    """Перечень `iso_codes` общего файла знаков; любой изъян — FATAL и выход."""
    raw = _read_currency_file(path)
    codes = raw.get("iso_codes") if isinstance(raw, dict) else None
    if not isinstance(codes, list) or not codes or not all(isinstance(c, str) for c in codes):
        print(f"FATAL: в общем файле знаков валюты ({path}) нет перечня iso_codes")
        etl_debug_log.fail("no_shared_file")
        sys.exit(1)
    return frozenset(codes)

CURRENCY_SIGN_TO_CODE = _load_currency_sign_table(CURRENCY_SIGNS_PATH)
ISO_CURRENCY_CODES = _load_iso_currency_codes(CURRENCY_SIGNS_PATH)

def currency_code_of(value: Optional[str]) -> Optional[str]:
    """Код по значению: код ISO как есть, знак или написание — по таблице; иначе None («LEI» — не код)."""
    v = (value or "").strip()
    if not v:
        return None
    if v in ISO_CURRENCY_CODES:
        return v
    return CURRENCY_SIGN_TO_CODE.get(v)

def currency_from_altegio(sign: Optional[str]) -> Optional[str]:
    """Что выгрузка пишет в поле валюты по знаку Altegio: код по таблице (код как есть либо первые три
    знака, найденные в таблице); общий и незнакомый знак — как есть, до трёх знаков (ширина поля): по нему
    и по стране код ставит доводка подключения; пустой знак — None (пусто, не евро)."""
    v = (sign or "").strip()
    if not v:
        return None
    # Обрезок до поля тоже сверяется с таблицей: «грн.» даёт UAH, а не «грн».
    return currency_code_of(v) or currency_code_of(v[:3]) or v[:3]

def same_currency(a: Optional[str], b: Optional[str]) -> bool:
    """Одна ли валюта у двух значений поля — через таблицу знаков: «€» и «EUR» — одна."""
    na = currency_code_of(a) or (a or "").strip()
    nb = currency_code_of(b) or (b or "").strip()
    return na == nb

def _validate_timezone(tz_name: Optional[str]) -> Optional[str]:
    """Проверяет IANA timezone через zoneinfo. Невалидный → None."""
    if not tz_name:
        return None
    try:
        from zoneinfo import ZoneInfo
        ZoneInfo(tz_name)
        return tz_name
    except (KeyError, Exception):
        return None

# =============================================================================
# LOGGER
# =============================================================================

def _ts():    return datetime.datetime.now().strftime("%H:%M:%S.%f")[:-3]
def _rec(lv,ph,msg,**kw): e={"ts":_ts(),"level":lv,"phase":ph,"msg":msg,**kw}; _LOG.append(e); return e
def hdr(t):       print(f"\n{'═'*W}\n  {t}\n{'═'*W}"); _rec("HDR","–",t)
def log_phase(n,t): print(f"\n{'━'*W}\n  PHASE {n}: {t}\n{'━'*W}"); _rec("PHASE","–",t)
def info(ph,msg,**kw): _rec("INFO",ph,msg,**kw); print(f"  [INFO]  {ph:<14} {msg}")
def ok(ph,msg,**kw):   _rec("OK",  ph,msg,**kw); print(f"  [ OK ]  {ph:<14} {msg}")
def note(ph,msg,**kw):
    """Уведомление: данных нет, и это норма для нового или тихого салона.
    В отличие от warn() НЕ увеличивает _WARNINGS — иначе сигнал «загрузка с
    оговорками» горит у салона, который просто ещё не работал. Текст всё равно
    попадает в _LOG и в error_details под меткой [NOTE], чтобы оператор видел
    полную картину прогона."""
    _rec("NOTE",ph,msg,**kw); print(f"  [NOTE]  {ph:<14} {msg}")
def warn(ph,msg,**kw):
    global _WARNINGS; _WARNINGS+=1; _rec("WARN",ph,msg,**kw); print(f"  [WARN]  {ph:<14} {msg}")
def err(ph,msg,**kw):
    global _ERRORS;   _ERRORS+=1;   _rec("ERR", ph,msg,**kw); print(f"  [ERR]   {ph:<14} {msg}")
def api_log(ph,path,status,n,ms,extra=""):
    line=f"  HTTP {status}  {path:<40} n={n}  {ms:.0f}ms  {extra}"; _rec("API",ph,line); print(line)
def sb_log(ph,table,op,n,ms):
    line=f"  SB   {op:<8} {table:<30} n={n}  {ms:.0f}ms"; _rec("SB",ph,line); print(line)

def dry_log(ph,msg): _rec("DRY",ph,msg); print(f"  [DRY]   {ph:<14} {msg}")

class Stats:
    def __init__(self): self.d = {}
    def add(self, name, fetched=0, upserted=0, skipped=0, errors=0):
        s = self.d.setdefault(name, dict(fetched=0,upserted=0,skipped=0,errors=0))
        s["fetched"]+=fetched; s["upserted"]+=upserted; s["skipped"]+=skipped; s["errors"]+=errors
    def report(self) -> bool:
        print(f"\n{'═'*W}\n  ИТОГИ\n{'─'*W}")
        has_err = False
        for name, s in self.d.items():
            flag = "✅" if s["errors"]==0 else "❌"
            print(f"  {flag} {name:<22} fetch={s['fetched']:>5}  upsert={s['upserted']:>5}  "
                  f"skip={s['skipped']:>5}  err={s['errors']:>3}")
            if s["errors"]>0: has_err=True
        return has_err

STATS = Stats()

# =============================================================================
# HELPERS
# =============================================================================

def safe_data(body):
    """Безопасно извлечь body['data'] как list. None / не-list → []."""
    d = body.get("data") if isinstance(body, dict) else None
    return d if isinstance(d, list) else []

def safe_meta_total(body, key):
    """meta-итог полного списка из ответа Altegio. body['meta'] — dict
    ({'total_count': N} у услуг/категорий услуг и у клиентов — там итог приходит на
    ПЕРВОЙ странице пагинации; {'count': N} у мастеров/категорий товаров). У товаров
    и у транзакций итога нет вовсе: meta приходит пустым массивом (живая проба
    2026-08-30). Пустой список / отсутствие / нечисло → None: полнота НЕ
    подтверждается (диспетчер вернёт complete=False, сверка-по-отсутствию пропустит
    сущность)."""
    if not key or not isinstance(body, dict):
        return None
    meta = body.get("meta")
    if not isinstance(meta, dict):
        return None
    return safe_int(meta.get(key))

def safe_int(v, default=None):
    try:    return int(v)
    except: return default

def safe_float(v, default=0.0):
    try:    return float(v) if v not in (None,"","null") else default
    except: return default

def safe_str(v, maxlen=255):
    if v is None: return None
    s = str(v).strip(); return s[:maxlen] if s else None

# Ответ владельца `31` от 2026-11-30: названия каталога приходят из Altegio с кодами HTML
# («&amp;», у одного из салонов и двойное «&amp;amp;») и клиенту ушли бы так. Раскодируются
# ТОЛЬКО названия каталога — услуга, категория, должность, имя и специализация мастера — и ТОЛЬКО
# закрытый набор кодов ниже, до трёх проходов (двойной код снимается целиком). Набор намеренно не
# весь HTML: близнец в приёме уведомлений (`pyCatalogStr`, server/services/webhook-inbound-client-handler.ts)
# обязан давать тот же результат — правишь набор здесь, правь там тем же заходом. Кодов «<» и «>»
# (и их числовых форм) в наборе нет намеренно: настоящая угловая скобка в названии стала бы разметкой
# там, где название показывается как HTML (находка ревью 2026-11-30).
_CATALOG_ENTITY_RE = re.compile(r'&(amp|quot|apos|nbsp|#39|#[0-9]{1,7}|#[xX][0-9a-fA-F]{1,6});')
_CATALOG_ENTITY = {"amp": "&", "quot": '"', "apos": "'", "nbsp": " ", "#39": "'"}
_CATALOG_NUMERIC_KEPT = (0x3C, 0x3E)

def _catalog_entity(m):
    code = m.group(1)
    if code in _CATALOG_ENTITY: return _CATALOG_ENTITY[code]
    try:
        n = int(code[2:], 16) if code[1:2] in ("x", "X") else int(code[1:])
        if n in _CATALOG_NUMERIC_KEPT: return m.group(0)
        return chr(n) if 0 < n <= 0x10FFFF and not (0xD800 <= n <= 0xDFFF) else m.group(0)
    except ValueError:
        return m.group(0)

def catalog_str(v, maxlen=255):
    """safe_str для названия каталога: сперва раскодировать коды HTML (до трёх проходов), потом
    обрезать пробелы и длину — как safe_str."""
    if v is None: return None
    s = str(v)
    for _ in range(3):
        t = _CATALOG_ENTITY_RE.sub(_catalog_entity, s)
        if t == s: break
        s = t
    s = s.strip(); return s[:maxlen] if s else None

# ARCH-090 FR-2 (серия catalog_names, блок 1.1): потолок длины названия из Altegio в новых полях
# (booking_title, print_title, переводы салона). Колонка title и её потолок 255 не меняются.
# КОПИЯ CATALOG_NAMES.altegio_title_max_chars (server/lib/defaults.ts): правится вместе с хозяином;
# равенство сверяет программа сверки (блок 1.2 серии) и станок scripts/etl-catalog-names-check.py.
CATALOG_ALTEGIO_TITLE_MAX = 1000

def catalog_altegio_title(d, key):
    """ARCH-090 FR-1, FR-2: название из Altegio для нового поля — тем же приведением, что title
    (коды HTML, края), потолок CATALOG_ALTEGIO_TITLE_MAX. Ключ в ответе есть, значение пустое или
    null — '' (пусто у салона); ключа нет — None (не загружено)."""
    if not isinstance(d, dict) or key not in d: return None
    return catalog_str(d.get(key), CATALOG_ALTEGIO_TITLE_MAX) or ''

def catalog_altegio_description(d, key, clean):
    """ARCH-090 FR-1, FR-2: описание из Altegio простым текстом (clean — html_to_text для мастера и
    должности, service_comment_text для услуги). Результат пустой или без единой буквы и цифры —
    ''; ключа в ответе нет — None (не загружено)."""
    if not isinstance(d, dict) or key not in d: return None
    text = clean(d.get(key))
    if not isinstance(text, str) or not any(ch.isalnum() for ch in text): return ''
    return text

def catalog_flag(v):
    """ARCH-090 FR-1: признак мастера из Altegio — логическое как есть, число 0/1 — в логическое,
    иное (в том числе нет ключа) — None."""
    if isinstance(v, bool): return v
    if isinstance(v, (int, float)) and v in (0, 1): return bool(v)
    return None

def catalog_hidden(v):
    """ARCH-090 FR-1: «скрыт» мастера (← hidden): число — != 0, логическое — как есть, иное — None."""
    if isinstance(v, bool): return v
    if isinstance(v, (int, float)): return v != 0
    return None

def catalog_text_field(v, maxlen):
    """ARCH-090 FR-1: строка из Altegio — обрезанная по краям и по длине; не строка — None."""
    if not isinstance(v, str): return None
    return v.strip()[:maxlen]

def catalog_contact(d, key, maxlen):
    """ARCH-090 FR-1, NFR-4: почта или телефон мастера. Строка — обрезанная; ключ есть со значением
    null — '' (пусто); ключа нет — None (не загружено). Значение нигде не печатается."""
    if not isinstance(d, dict) or key not in d: return None
    v = d.get(key)
    return '' if v is None else catalog_text_field(v, maxlen)

# Справочник языков Altegio (ARCH-090 FR-3, FR-4): GET /languages читается ОДИН раз за прогон
# процесса (кэш модуля; неудача кэшируется тоже). Соответствие «номер языка → код (iso)»; своей
# таблицы соответствий нет нигде (инвариант 6 ARCH-090). Между салонами не сбрасывается намеренно.
_LANGUAGES = {"done": False, "map": None, "why": ""}

def altegio_languages(api):
    """Словарь {номер языка: iso} либо None (не прочитался: не 200, не success, пустой список,
    сбой вызова). Причина неудачи — в _LANGUAGES['why']. Записи с iso '__' и пустым iso пропускаются."""
    st = _LANGUAGES
    if st["done"]: return st["map"]
    st["done"] = True
    try:
        code, body, ms = api.get("/languages")
        data = safe_data(body)
        api_log("languages", "/languages", code, len(data), ms)
        if code != 200 or not (isinstance(body, dict) and body.get("success")):
            st["why"] = f"HTTP {code}, ответ не success"
        elif not data:
            st["why"] = "пустой список"
        else:
            langs = {}
            for item in data:
                if not isinstance(item, dict): continue
                lid = safe_int(item.get("id"))
                iso = str(item.get("iso") or "").strip().lower()
                if lid is None or not iso or iso == "__": continue
                langs[lid] = iso
            if langs: st["map"] = langs
            else:     st["why"] = "в ответе нет ни одного языка с кодом"
    except Exception as e:
        st["why"] = f"{type(e).__name__}: {str(e)[:200]}"
    return st["map"]

def catalog_translations_langs(ph, one, many, data, api):
    """ARCH-090 FR-3, FR-4: можно ли писать altegio_translations в этом прогоне. Всё или ничего:
    колонка входит в строки, только если у КАЖДОГО элемента непустого ответа ключ translations есть
    и это список (пачка записи заполнила бы недостающий столбец пустым и стёрла бы прежнее) И
    справочник языков прочитался. Иначе — предупреждение в журнал прогона и None (колонки в строках
    нет). one — «услуги»/«категории» для «ни у одной …», many — «услуг»/«категорий» для «у N из M»."""
    if not data: return None
    bad = sum(1 for d in data if not (isinstance(d, dict) and isinstance(d.get("translations"), list)))
    if bad:
        if bad == len(data):
            warn(ph, f"ключа translations нет ни у одной {one} из {len(data)} — "
                     f"altegio_translations в этом прогоне не пишется, прежнее остаётся")
        else:
            warn(ph, f"ключа translations нет у {bad} из {len(data)} {many} — "
                     f"altegio_translations в этом прогоне не пишется, прежнее остаётся")
        return None
    langs = altegio_languages(api)
    if not langs:
        warn("languages", f"справочник языков не прочитан ({_LANGUAGES['why']}) — "
                          f"altegio_translations ({many}) в этом прогоне не пишется, прежнее остаётся")
        return None
    return langs

def catalog_salon_translations(d, langs):
    """ARCH-090 FR-3: {iso: текст} из translations элемента ([{language_id, translation}]). Текст —
    приведением названий; пустые и неизвестные language_id пропускаются; нет переводов — {}."""
    out = {}
    for t in d.get("translations") or []:
        if not isinstance(t, dict): continue
        iso = langs.get(safe_int(t.get("language_id")))
        if not iso: continue
        text = catalog_str(t.get("translation"), CATALOG_ALTEGIO_TITLE_MAX)
        if text: out[iso] = text
    return out

# Код языка для заголовка Accept-Language: «ru», «en», «pt-BR».
_LANG_CODE_RE = re.compile(r"[A-Za-z]{2,3}(-[A-Za-z0-9]{2,8})*")

def salon_language(v):
    """Основной язык салона (b_company.default_language) для запроса к Altegio либо None — язык не
    называется, и Altegio сам решает, каким языком ответить (с 10.12.2026 — английским переводом)."""
    code = str(v or "").strip()
    return code if _LANG_CODE_RE.fullmatch(code) else None

def _translations_map(data, langs, id_col):
    """{номер элемента: {iso: текст}} — переводы салона из ответа Altegio. Номер — как у фаз 3 и 4:
    id, а нет его — service_id либо category_id."""
    out, alt = {}, id_col[len("altegio_"):]
    for d in data:
        eid = safe_int(d.get("id") or d.get(alt)) if isinstance(d, dict) else None
        if eid and isinstance(d.get("translations"), list):
            out[eid] = catalog_salon_translations(d, langs)
    return out

def catalog_keep_lost_translations(ph, api, sb, cpk, cfg, data, langs):
    """Переводы салона для записи — {номер: {iso: текст}} — либо None: колонку в этом прогоне не писать.

    Altegio временами присылает переводы пустыми, хотя у салона они есть: у всех элементов сразу или
    у части (27.12.2026 у одного салона пропали 13 из 190, а соседнее чтение той же минуты их отдало).
    Поэтому пропажу — у нас перевод был, пришла пустота — проверяет второе чтение того же списка:
      · второе чтение перевод отдало — пишется он;
      · пусто в обоих — перевод снят салоном, пишется {};
      · ответ, где переводы пусты у ВСЕХ, снятием не считается, и сорванное второе чтение тоже:
        остаётся прежнее (решения владельца 21 и 11 от 2026-12-27).
    Края: салон, снявший переводы у всех элементов до одного, останется у нас с прежними; пропажа одного
    языка из нескольких пропажей не считается — пишется пришедшее.
    Наши переводы не прочитались — судить о пропаже нечем: None, прежнее остаётся."""
    got = _translations_map(data, langs, cfg["id_col"])
    ours = sb.select_translations(cfg["table"], cfg["id_col"], cpk)
    if ours is None:
        warn(ph, "наши переводы салона не прочитались — altegio_translations в этом прогоне "
                 "не пишется, прежнее остаётся")
        return None
    lost = [i for i, tr in got.items() if not tr and ours.get(i)]
    if not lost:
        return got
    path = cfg["endpoint"].format(cid=api.cid)
    try:
        code, body, ms = api.get(path, {"include": "translations"}, lang=api.salon_lang)
    except Exception as e:  # второе чтение — перепроверка: её обрыв не роняет загрузку салона
        code, body, ms = 0, {"error": f"{type(e).__name__}"}, 0
    again_data = safe_data(body)
    api_log(ph, path, code, len(again_data), ms, "повторное чтение переводов")
    read_ok = code == 200 and isinstance(body, dict) and bool(body.get("success"))
    again = _translations_map(again_data, langs, cfg["id_col"]) if read_ok else {}
    first_trusted, again_trusted = any(got.values()), any(again.values())
    returned = kept = removed = 0
    for i in lost:
        if again.get(i):
            got[i] = again[i]; returned += 1
        elif first_trusted and again_trusted and i in again:
            removed += 1
        else:
            got[i] = ours[i]; kept += 1
    note(ph, f"переводы салона пришли пустыми у {len(lost)} из {len(got)}, а у нас они были: повторное "
             f"чтение вернуло {returned}, прежние оставлены у {kept}, сняты салоном {removed}")
    return got

def parse_date(v):
    if not v: return None
    s = str(v)
    if s.isdigit():
        try: return datetime.datetime.fromtimestamp(int(s)).strftime("%Y-%m-%d")
        except: return None
    if len(s) >= 10:
        try: datetime.date.fromisoformat(s[:10]); return s[:10]
        except: pass
    return None

def parse_dt(v):
    if not v: return None
    s = str(v).strip()
    if not s: return None
    # Unix timestamp (числовая строка)
    if s.isdigit():
        try:
            return datetime.datetime.fromtimestamp(int(s), tz=datetime.timezone.utc).isoformat()
        except:
            return None
    # ISO 8601 — fromisoformat (Python 3.11+) корректно парсит "+03:00", "+0300", "Z"
    try:
        # Нормализуем "+0300" → "+03:00" для совместимости со старыми форматами Altegio
        if len(s) >= 24 and (s[-5] == '+' or s[-5] == '-') and s[-3] != ':':
            s = s[:-2] + ':' + s[-2:]
        # Убираем 'Z' → '+00:00' (fromisoformat в 3.10 не понимает 'Z')
        if s.endswith('Z'):
            s = s[:-1] + '+00:00'
        dt = datetime.datetime.fromisoformat(s)
        # Если naive (без TZ) — НЕ предполагаем UTC, оставляем naive.
        # Возвращаем ISO с TZ. Supabase сам конвертирует в UTC при INSERT в timestamptz.
        # ВНИМАНИЕ: пояс в строке Altegio — сдвиг салона на день ОТВЕТА, а не на день
        # события. Для настоящих моментов (create_date, last_change_date) он верен.
        # Для времени записи (datetime) цифры — часы салона, и через перевод часов
        # пояс строки врёт на час: такое поле читается parse_dt_salon_local.
        return dt.isoformat()
    except (ValueError, TypeError):
        pass
    # Fallback на старый формат без TZ — оставляем naive (баг-совместимо)
    for fmt in ("%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.datetime.strptime(s[:19], fmt).isoformat()
        except:
            pass
    return s[:19] if len(s) >= 19 else None

def parse_dt_salon_local(v, tz_name):
    """Дата и время строки Altegio как МЕСТНОЕ время салона → момент в UTC (ISO).

    ЗАЧЕМ (ARCH-048 FR-19, решения владельца «Время платежей» 21 блока 1.2 и «Время
    денежных операций» 21 ревью архитектуры). У денежной операции, привязанной
    к визиту, поле date несёт время визита по часам салона, но с чужим поясом:
    салон в Афинах, а в строке «+04:00» (knowledge/ALTEGIO_RECORDS_API.md §E.2,
    finances_operation). parse_dt честно учитывает этот пояс — и момент уезжает
    на час раньше местного. Здесь пояс строки отбрасывается, цифры даты и времени
    читаются в поясе салона (b_company.timezone) и переводятся в UTC — правило дома
    о времени: naive-время Altegio переводится только с поясом салона.

    Число-метка времени (секунды эпохи) — уже момент, а не часы салона: его
    переводит parse_dt как есть. Пояса салона нет или он не читается — None:
    решение, чем заменить, остаётся за вызывающим (phase9 берёт parse_dt)."""
    if not v or not tz_name:
        return None
    s = str(v).strip()
    if not s or s.isdigit():
        return None
    try:
        from zoneinfo import ZoneInfo
        tz = ZoneInfo(tz_name)
    except Exception:
        return None
    head = s[:19].replace("T", " ")
    naive = None
    for fmt, width in (("%Y-%m-%d %H:%M:%S", 19), ("%Y-%m-%d %H:%M", 16)):
        try:
            naive = datetime.datetime.strptime(head[:width], fmt)
            break
        except ValueError:
            continue
    if naive is None:
        return None
    return naive.replace(tzinfo=tz).astimezone(datetime.timezone.utc).isoformat()

def now_iso():  return datetime.datetime.utcnow().isoformat()

def should_skip(last_change):
    if not INCREMENTAL or not _LAST_SYNC_AT or not last_change: return False
    try:    return last_change <= _LAST_SYNC_AT
    except: return False

# =============================================================================
# ALTEGIO API
# =============================================================================

class Altegio:
    """Обращения к Altegio от имени одного салона.

    Ключ салона витрины — часовой ключ приложения (серия altegio_oauth): сервер меняет его
    в строке салона раз в час, а прогон на большом салоне идёт дольше часа. Поэтому на отказ
    «нет доступа» (HTTP 401) класс один раз перечитывает ключ салона из базы (`reread` —
    функция без аргументов, отдаёт пару (ключ партнёра, ключ пользователя) или None) и
    повторяет то же обращение с перечитанным ключом. Повтор один на обращение: второй 401 —
    ошибка салона в итоге прогона (`err`), а не молчаливо недополученные данные; ключ, отвергнутый
    и на повторе, запоминается, и пока в базе он же, следующие 401 салона идут без повтора. Отказ
    «нет права» (403) ключом не лечится и повтора не будит. Ключ получает только сервер;
    загрузчик его читает и в Altegio за ним не ходит."""

    def __init__(self, cid: str, p_token: str, u_token: str, reread=None):
        self.cid = cid
        self.sess = requests.Session()
        self.sess.headers.update({"Accept": "application/vnd.api.v2+json"})
        self._set_tokens(p_token, u_token)
        self._reread = reread
        self._refused_key = None  # пара ключей, которую Altegio отверг и на повторе
        self.auth_refused = 0    # отказов «нет доступа», не вылеченных перечитанным ключом
        # Основной язык салона (phase1_company). Называется только там, откуда берутся названия услуг:
        # списки с признаком salon_lang в ENTITY_FETCH и записи. На прочих запросах — нет намеренно:
        # язык меняет и подписи самого Altegio (статью расхода, единицу товара, страну).
        self.salon_lang = None
        self._last_req = 0.0

    def _set_tokens(self, p_token, u_token):
        self._tokens = (p_token, u_token)
        self.sess.headers.update({"Authorization": f"Bearer {p_token}, User {u_token}"})

    def _after_401(self, path, send, answer):
        """Один повтор обращения после 401 с ключом, перечитанным из базы. Значения ключа
        в журнал не пишутся — только «новый» или «тот же»."""
        tokens = None
        if self._reread is not None:
            try:
                tokens = self._reread()
            except Exception as e:
                warn("api", f"перечитать ключ салона после 401 не удалось: {e}")
        if not tokens or not tokens[0] or not tokens[1]:
            self.auth_refused += 1
            err("api", f"HTTP 401 на {path}: Altegio отказал «нет доступа», ключ салона "
                       f"не перечитался — ответ этого обращения не получен")
            return answer
        changed = tokens != self._tokens
        self._set_tokens(*tokens)
        if tokens == self._refused_key:
            # Этот ключ Altegio уже отверг и на повторе: второй повтор с ним — лишний запрос
            # на каждое обращение салона до конца его загрузки. Сменится ключ в базе — повтор вернётся.
            self.auth_refused += 1
            err("api", f"HTTP 401 на {path}: ключ салона в базе тот же, что Altegio уже отверг "
                       f"на повторе, — без повтора, ответ этого обращения не получен")
            return answer
        again = send()
        which = "новым" if changed else "тем же"
        if again[0] == 401:
            self._refused_key = tokens
            self.auth_refused += 1
            err("api", f"HTTP 401 на {path}: Altegio отказал «нет доступа» и после повтора "
                       f"с {which} ключом из базы — ответ этого обращения не получен")
        else:
            info("api", f"HTTP 401 на {path}: ключ салона перечитан, повтор с {which} "
                        f"ключом — HTTP {again[0]}")
        return again

    def get(self, path, params=None, lang=None):
        """lang — язык ответа (заголовок Accept-Language); не назван — запрос прежний."""
        answer = self._get(path, params, lang)
        if answer[0] == 401:
            return self._after_401(path, lambda: self._get(path, params, lang), answer)
        return answer

    def post(self, path, json_body=None):
        answer = self._post(path, json_body)
        if answer[0] == 401:
            return self._after_401(path, lambda: self._post(path, json_body), answer)
        return answer

    def _get(self, path, params=None, lang=None):
        url = f"{BASE_URL}{path}"
        extra = {"headers": {"Accept-Language": lang}} if lang else {}
        for attempt in range(1, RETRY_MAX + 2):
            elapsed = time.monotonic() - self._last_req
            if elapsed < API_PAUSE: time.sleep(API_PAUSE - elapsed)
            try:
                t0 = time.monotonic()
                r  = self.sess.get(url, params=params, timeout=TIMEOUT, **extra)
                ms = (time.monotonic()-t0)*1000; self._last_req = time.monotonic()
                try:    body = r.json()
                except: body = {"_raw": r.text[:500]}
                if r.status_code == 429:
                    wait = min(10*(2**(attempt-1)), 60)
                    warn("api", f"429 попытка {attempt}, ждём {wait}s")
                    if attempt > RETRY_MAX: return 429, body, ms
                    time.sleep(wait); continue
                if r.status_code >= 500:
                    if attempt > RETRY_MAX: return r.status_code, body, ms
                    time.sleep(5); continue
                return r.status_code, body, ms
            except requests.Timeout:
                if attempt > RETRY_MAX: return 0, {"error":"Timeout"}, 0
                time.sleep(5*attempt)
            except requests.ConnectionError as e:
                if attempt > RETRY_MAX: return 0, {"error":str(e)}, 0
                time.sleep(5)
        return 0, {"error":"Max retries"}, 0

    def _post(self, path, json_body=None):
        url = f"{BASE_URL}{path}"
        for attempt in range(1, RETRY_MAX + 2):
            elapsed = time.monotonic() - self._last_req
            if elapsed < API_PAUSE: time.sleep(API_PAUSE - elapsed)
            try:
                t0 = time.monotonic()
                r  = self.sess.post(url, json=json_body, timeout=TIMEOUT)
                ms = (time.monotonic()-t0)*1000; self._last_req = time.monotonic()
                try:    body = r.json()
                except: body = {"_raw": r.text[:500]}
                if r.status_code == 429:
                    wait = min(10*(2**(attempt-1)), 60)
                    warn("api", f"429 попытка {attempt}, ждём {wait}s")
                    if attempt > RETRY_MAX: return 429, body, ms
                    time.sleep(wait); continue
                if r.status_code >= 500:
                    if attempt > RETRY_MAX: return r.status_code, body, ms
                    time.sleep(5); continue
                return r.status_code, body, ms
            except requests.Timeout:
                if attempt > RETRY_MAX: return 0, {"error":"Timeout"}, 0
                time.sleep(5*attempt)
            except requests.ConnectionError as e:
                if attempt > RETRY_MAX: return 0, {"error":str(e)}, 0
                time.sleep(5)
        return 0, {"error":"Max retries"}, 0

    def fetch_pages(self, ph, path, base_params):
        results, page = [], 1
        while page <= MAX_PAGES:
            params = {**base_params, "page": page, "count": PAGE_SIZE}
            code, body, ms = self.get(path, params)
            data = safe_data(body)
            api_log(ph, path, code, len(data), ms, f"page={page}")
            if code != 200 or not body.get("success"): break
            if not data: break
            results.extend(data)
            _progress_tick(len(data))
            if len(data) < PAGE_SIZE: break
            page += 1
        return results

    def fetch_records_chunked(self, ph, path, date_from, date_to, extra_params=None):
        # Записи несут названия услуг — читаются на основном языке салона (salon_lang).
        d_from = datetime.date.fromisoformat(date_from)
        d_to   = datetime.date.fromisoformat(date_to)
        results, seen_ids = [], set()
        cur = d_from
        while cur <= d_to:
            month_end = min(
                datetime.date(cur.year + (cur.month // 12), (cur.month % 12) + 1, 1)
                - datetime.timedelta(days=1), d_to
            )
            params = {"start_date": cur.strftime("%Y-%m-%d"),
                      "end_date":   month_end.strftime("%Y-%m-%d"),
                      "page": 1, "count": PAGE_SIZE}
            if extra_params:
                params.update(extra_params)
            page = 1
            while page <= MAX_PAGES:
                code, body, ms = self.get(path, {**params, "page": page}, lang=self.salon_lang)
                data = safe_data(body)
                api_log(ph, path, code, len(data), ms, f"{cur}–{month_end} page={page}")
                if code != 200 or not body.get("success"): break
                if not data: break
                new_count = 0
                for rec in data:
                    rid = safe_int(rec.get("id"))
                    if rid and rid not in seen_ids:
                        seen_ids.add(rid); results.append(rec); new_count += 1
                _progress_tick(new_count)
                if len(data) < PAGE_SIZE: break
                page += 1
            cur = month_end + datetime.timedelta(days=1)
        return results

    def fetch_complete_list(self, cfg, extra_params=None):
        """Унифицированная complete-aware выгрузка ПОЛНОГО списка сущности ядра.
        Возвращает (records, complete). Стратегию полноты диктует cfg['fetch_mode']
        (не вызывающая фаза) — это и есть унификация: один вход для всех сущностей,
        по которым отслеживаем удаление. complete=True ТОЛЬКО при доказанно полной
        выгрузке — сверку-по-отсутствию (Block 4) включать лишь при complete=True,
        иначе оборванная/обрезанная выгрузка приняла бы недополученные записи за
        «исчезнувшие» (массовое ложное удаление).

          full_get — Altegio отдаёт весь список ОДНИМ GET + meta-итог. Полнота =
                     200 + success + len(data) == meta[total_key]. page/count НЕ
                     шлём: эндпоинт их игнорирует, постраничный обход тут зациклился
                     бы. Услуги / мастера / категории услуг / категории товаров.
          paged    — НАСТОЯЩАЯ пагинация. Обход идёт до чистого выхода (короткая/
                     пустая страница) без HTTP-обрыва и без упора в MAX_PAGES;
                     per-page гард 200 + success; дедуп по id (как phase9).
                     Полнота: задан total_key — сверка числа собранных с meta-итогом
                     ПЕРВОЙ страницы (клиенты: total_count); total_key=None — итога
                     нет вовсе, полнотой считается сам чистый выход (товары: meta
                     приходит пустым массивом).
        extra_params — параметры вызывающей фазы (напр. changed_after у клиентов в
                     fast). Режим/окно — забота фазы, не движка."""
        ph   = cfg["entity"]
        path = cfg["endpoint"].format(cid=self.cid)
        mode = cfg["fetch_mode"]
        lang = self.salon_lang if cfg.get("salon_lang") else None

        # ключ id в СЫРЬЕ Altegio для дедупа страниц — из конфига (товары=good_id,
        # остальные=id), чтобы движок оставался конфиг-управляемым (новая сущность =
        # строка в ENTITY_FETCH, без правок здесь). cfg['id_col'] — это НАШ столбец
        # для сверки Block 4, raw_id_key — поле в ответе Altegio.
        raw_id_key = cfg.get("raw_id_key", "id")

        if mode == "full_get":
            code, body, ms = self.get(path, extra_params, lang=lang)
            data = safe_data(body)
            api_log(ph, path, code, len(data), ms, mode)
            # Жёсткий сбой выгрузки = ошибка прогона (поднимает _ERRORS, отражается в
            # вердикте Stats.report). НЕ warn: иначе оборванная выгрузка у одного из
            # десятков салонов прошла бы тихо (красный флаг №1 горизонта 100+).
            if code != 200 or not (isinstance(body, dict) and body.get("success")):
                err(ph, f"выгрузка не удалась: HTTP {code} → complete=False")
                return data, False
            total    = safe_meta_total(body, cfg.get("total_key"))
            complete = (total is not None and len(data) == total)
            # Мягкий случай: ответ штатный (200+success), но meta не подтвердила
            # полноту (итог не пришёл/не сошёлся) — это не сбой выгрузки, а
            # невозможность ДОКАЗАТЬ полноту → warn + complete=False (сверка пропустит).
            if not complete:
                warn(ph, f"meta-итог не подтвердил полноту "
                         f"(len={len(data)}, meta[{cfg.get('total_key')}]={total}) → complete=False")
            _progress_tick(len(data))
            return data, complete

        # mode == "paged"
        # total_key задан → полнота доказывается сверкой с meta-итогом ПЕРВОЙ страницы,
        # а короткая страница остаётся лишь признаком конца обхода. Наивный признак
        # «страница короче запрошенной = последняя» доказательством не является: ручка,
        # молча урезающая count, отдаёт короткую первую страницу, и обрезанная выгрузка
        # проходит как полная (живая проба 2026-08-30: GET /clients при count=500 вернул
        # 20 записей вместо 2458 без единой ошибки). total_key=None → сверять нечем,
        # поведение прежнее (товары: meta приходит пустым массивом).
        results, page, seen, complete = [], 1, set(), False
        total_key  = cfg.get("total_key")
        meta_total = None
        base = extra_params or {}
        while page <= MAX_PAGES:
            params = {**base, "page": page, "count": PAGE_SIZE}
            code, body, ms = self.get(path, params, lang=lang)
            data = safe_data(body)
            api_log(ph, path, code, len(data), ms, f"{mode} page={page}")
            # Обрыв В СЕРЕДИНЕ пагинации = ошибка прогона: вернём частичные данные
            # (upsert безвреден, ничего не удаляет), но complete=False И _ERRORS — сбой
            # виден в вердикте, а не маскируется частичным «успехом» фазы.
            if code != 200 or not (isinstance(body, dict) and body.get("success")):
                err(ph, f"обрыв выгрузки: HTTP {code} page={page} → complete=False")
                break
            if page == 1 and total_key:
                meta_total = safe_meta_total(body, total_key)
            if not data:
                complete = True
                break
            new = 0
            for rec in data:
                rid = safe_int(rec.get(raw_id_key) or rec.get("id"))
                if rid is None:
                    results.append(rec); continue  # без id не дедупим, но не теряем
                if rid not in seen:
                    seen.add(rid); results.append(rec); new += 1
            _progress_tick(new)
            if len(data) < PAGE_SIZE:
                complete = True
                break
            page += 1
        # Упор в MAX_PAGES без чистого выхода = неполнота выгрузки = ошибка прогона.
        if page > MAX_PAGES and not complete:
            err(ph, f"упор в MAX_PAGES={MAX_PAGES} → complete=False (выгрузка неполна)")
        # Сверка с обещанным итогом — последнее слово о полноте. Считается только там,
        # где обход дошёл до чистого выхода: при обрыве и упоре в MAX_PAGES complete уже
        # False и ошибка прогона уже поднята выше. Мягкий случай (штатные ответы, но итог
        # не пришёл / не сошёлся) — не сбой выгрузки, а невозможность ДОКАЗАТЬ полноту:
        # warn + complete=False, сверка-по-отсутствию сущность пропустит.
        #
        # ОГОВОРКА 1: БЫСТРЫЙ РЕЖИМ. Обоснование total_key у клиентов снято полным
        # режимом (полный обход /clients: собрано 2458, meta-итог 2458), но эта же
        # проверка работает и в fast, где фаза шлёт changed_after — то есть тянет
        # не весь справочник, а его кусок. Ложных замечаний это не даёт: при
        # changed_after Altegio отдаёт итог ПО ИНКРЕМЕНТАЛЬНОЙ ВЫБОРКЕ, а не по
        # всему справочнику, а при пустой выборке — честный total_count: 0 (живая
        # проба 2026-08-30). Обе стороны равенства считаются по одному и тому же
        # куску, поэтому сверка сходится и в быстром режиме тоже.
        # ОГОВОРКА 2: РЕДКОЕ НЕСОВПАДЕНИЕ ШТАТНО И ЛЕЧИТСЯ САМО. Итог снимается
        # с ПЕРВОЙ страницы, а список собирается за все страницы обхода (у клиентов
        # одного из наших салонов — 25 запросов): клиент, заведённый или удалённый в Altegio
        # посреди обхода, даёт законное расхождение → complete=False → сверка-
        # по-отсутствию в этом прогоне пропущена и пройдёт в следующем. Это не
        # поломка и не повод ослаблять проверку: цена пропуска — отложенное
        # гашение, цена ложного complete=True — гашение живых записей.
        if complete and total_key:
            if meta_total is None:
                warn(ph, f"meta-итог не пришёл (meta[{total_key}]) → complete=False: "
                         f"полноту доказать нечем (собрано={len(results)})")
                complete = False
            elif len(results) != meta_total:
                warn(ph, f"meta-итог не подтвердил полноту "
                         f"(собрано={len(results)}, meta[{total_key}]={meta_total}) → complete=False")
                complete = False
        return results, complete

# =============================================================================
# SUPABASE CLIENT
# =============================================================================

# Коды PostgreSQL, при которых виновата сама строка, а не связь, права или устройство таблицы:
# весь класс 22 (ошибка данных: переполнение числа, слишком длинная строка, негодная дата),
# пусто в обязательном поле, ссылка в никуда, нарушенная проверка поля.
_ROW_CONTENT_ERROR_CODES = {"23502", "23503", "23514"}

def _db_error_code(e) -> str:
    code = getattr(e, "code", None)
    if not code and getattr(e, "args", None) and isinstance(e.args[0], dict):
        code = e.args[0].get("code")
    if not code:
        m = re.search(r"'code':\s*'([0-9A-Z]{5})'", str(e))
        code = m.group(1) if m else ""
    return str(code or "")

def _is_row_content_error(e) -> bool:
    code = _db_error_code(e)
    return code.startswith("22") or code in _ROW_CONTENT_ERROR_CODES

def _db_error_text(e) -> str:
    msg = getattr(e, "message", None)
    det = getattr(e, "details", None)
    if msg:
        return f"{msg}" + (f" ({det})" if det else "")
    return str(e)[:300]

def _row_key(row) -> str:
    keys = [k for k in row if k.startswith("altegio_") and k.endswith("_id") and row.get(k) is not None]
    return ", ".join(f"{k}={row[k]}" for k in keys[:3]) or "ключ не назван"

class _RejectBudgetExceeded(Exception):
    """Отвергнутых строк больше порога вызова — откладывание прекращается, прогон падает."""
    def __init__(self, cause):
        super().__init__(str(cause)); self.cause = cause

class SB:
    def __init__(self, url, key):
        self.client: SupabaseClient = create_client(url, key)

    def _write_isolating(self, op, table, batch, kwargs, rejected, allowed, written):
        """Пишет пачку одним запросом. Отвергнутую по содержимому строк — делит пополам, пока
        не останутся одиночные строки: годные ложатся, негодные идут в rejected. Запрос пачки —
        одна транзакция: отвергнутая пачка не оставляет в базе ничего, повтор половин безопасен.
        Записанное копится в written[0] — и тогда, когда потолок пробит посреди пачки.
        Сбой другого рода (связь, права, устройство таблицы) поднимается как прежде."""
        try:
            q = self.client.table(table)
            r = (q.upsert(batch, **kwargs) if op == "UPSERT" else q.insert(batch)).execute()
            written[0] += len(r.data) if r.data else len(batch)
        except Exception as e:
            if not _is_row_content_error(e):
                raise
            if len(batch) == 1:
                rejected.append((batch[0], e))
                if len(rejected) > allowed or _REJECTED_RUN + len(rejected) > REJECT_MAX_ROWS_RUN:
                    raise _RejectBudgetExceeded(e)
                return
            mid = len(batch) // 2
            self._write_isolating(op, table, batch[:mid], kwargs, rejected, allowed, written)
            self._write_isolating(op, table, batch[mid:], kwargs, rejected, allowed, written)

    def _write_batches(self, ph, table, rows, op, kwargs):
        """Общий путь записи пачками для upsert_batch и insert_batch. Возвращает (записано, всё ли
        хорошо). Отложенные строки в пределах потолков — предупреждение, вызов считается удачным;
        сверх потолка — ошибка прогона, как прежде, и до конца прогона салона без дробления."""
        global _REJECTED_RUN, _ISOLATE_OFF
        total, all_ok = 0, True
        allowed = min(REJECT_MAX_ROWS, int(REJECT_MAX_SHARE * len(rows)))
        if len(rows) >= 2:
            allowed = max(1, allowed)
        else:
            allowed = 0
        rejected: List[Any] = []
        budget_hit = False
        verb = "upsert" if op == "UPSERT" else "insert"
        for i in range(math.ceil(len(rows)/SB_BATCH)):
            batch = rows[i*SB_BATCH:(i+1)*SB_BATCH]
            t0 = time.monotonic()
            written = [0]
            try:
                # Вызов из одной строки не дробится: откладывать нечего, отказ — ошибка, как прежде,
                # и дробление у прочих вызовов прогона он не выключает.
                if not _ISOLATE_OFF and len(rows) >= 2:
                    self._write_isolating(op, table, batch, kwargs, rejected, allowed, written)
                else:
                    q = self.client.table(table)
                    r = (q.upsert(batch, **kwargs) if op == "UPSERT" else q.insert(batch)).execute()
                    written[0] += len(r.data) if r.data else len(batch)
                sb_log(ph, table, op, written[0], (time.monotonic()-t0)*1000)
                _progress_tick(0)
            except _RejectBudgetExceeded as e:
                all_ok, _ISOLATE_OFF, budget_hit = False, True, True
                err(ph, f"{verb} {table}: база отвергла строк больше потолка (вызов — {allowed} из "
                        f"{len(rows)}, прогон — {REJECT_MAX_ROWS_RUN}) — это не опечатка в данных, а "
                        f"поломка; дальше без дробления; первая причина: {_db_error_text(e.cause)}")
            except Exception as e:
                all_ok = False
                err(ph, f"{verb} {table}: {e}")
            total += written[0]
        if rejected and not budget_hit:
            _REJECTED_RUN += len(rejected)
            examples = "; ".join(f"[{_row_key(r)}] {_db_error_text(x)}" for r, x in rejected[:3])
            warn(ph, f"{verb} {table}: отложено строк {len(rejected)} из {len(rows)} — база не "
                     f"приняла их содержимое, остальные легли. {examples}")
            STATS.add(f"{table} отложено", fetched=len(rows), skipped=len(rejected))
        return total, all_ok

    def ping(self):
        try:
            self.client.table("b_company").select("company_id").limit(1).execute()
            ok("supabase", "Соединение установлено"); return True
        except Exception as e:
            err("supabase", f"Недоступен: {e}"); return False

    # С with_status=True — пара (строка, прочиталось ли): «строки нет» и «не прочиталось» вызывающий различает.
    # Без ключа — прежнее поведение: сбой чтения выглядит как отсутствие строки, с предупреждением в журнал прохода.
    def select_one(self, table, field, value, with_status=False):
        try:
            r = self.client.table(table).select("*").eq(field, value).limit(1).execute()
            row, read_ok = (r.data[0] if r.data else None), True
        except Exception as e:
            warn("supabase", f"select_one {table}.{field}={value}: {e}")
            row, read_ok = None, False
        return (row, read_ok) if with_status else row

    # Помощники записи (серия data_altegio, блок 1): с with_status=True сообщают о сбое —
    # вызывающий решает, идти ли дальше (стирать после сорванной записи, вставлять после
    # сорванного стирания). Без ключа — прежнее поведение: число строк, сбой в журнал прохода.
    def upsert_batch(self, ph, table, rows, on_conflict=None, with_status=False):
        if not rows: return (0, True) if with_status else 0
        if DRY_RUN:
            dry_log(ph, f"SKIP UPSERT {table} n={len(rows)}")
            return (0, True) if with_status else 0
        kwargs = {"on_conflict": on_conflict} if on_conflict else {}
        total, all_ok = self._write_batches(ph, table, rows, "UPSERT", kwargs)
        return (total, all_ok) if with_status else total

    def insert_batch(self, ph, table, rows, with_status=False):
        """Чистый INSERT — для таблиц без UNIQUE constraint."""
        if not rows: return (0, True) if with_status else 0
        if DRY_RUN:
            dry_log(ph, f"SKIP INSERT {table} n={len(rows)}")
            return (0, True) if with_status else 0
        total, all_ok = self._write_batches(ph, table, rows, "INSERT", {})
        return (total, all_ok) if with_status else total

    def delete_by_ids(self, ph, table, company_id, id_col, ids, with_status=False):
        """
        DELETE WHERE company_id = ? AND id_col IN (...).
        Вызывается перед INSERT для b_visit_service / b_visit_goods / b_visit_resource.
        with_status=True — возвращает (удалено, номера, чьё стирание сорвалось): по ним
        вызывающий не вставляет, иначе состав задвоится.
        """
        if not ids or DRY_RUN:
            if ids: dry_log(ph, f"SKIP DELETE {table} n={len(ids)}")
            return (0, []) if with_status else 0
        total, failed = 0, []
        for i in range(0, len(ids), 500):
            chunk = ids[i:i+500]
            t0 = time.monotonic()
            try:
                r  = (self.client.table(table).delete()
                      .eq("company_id", company_id)
                      .in_(id_col, chunk)
                      .execute())
                ms = (time.monotonic()-t0)*1000
                n  = len(r.data) if r.data else 0; total += n
                sb_log(ph, table, "DELETE", n, ms)
            except Exception as e:
                failed.extend(chunk)
                err(ph, f"delete {table}: {e}")
        return (total, failed) if with_status else total

    def delete_by_date_range(self, ph, table, company_id, date_col, d_from, d_to):
        """
        DELETE WHERE company_id = ? AND date_col BETWEEN d_from AND d_to.
        Для перезаписи дочерних зеркал, наполняемых по окну дат (например
        b_staff_schedule_interval): синк всегда покрывает непрерывное окно
        [d_from..d_to], поэтому чистим его целиком перед INSERT — это снимает
        и устаревшие интервалы дней, ставших выходными (для них INSERT не даст
        строк, а старые остались бы без range-delete).
        """
        if DRY_RUN:
            dry_log(ph, f"SKIP DELETE-RANGE {table} {d_from}..{d_to}")
            return 0
        t0 = time.monotonic()
        try:
            r = (self.client.table(table).delete()
                 .eq("company_id", company_id)
                 .gte(date_col, d_from)
                 .lte(date_col, d_to)
                 .execute())
            ms = (time.monotonic()-t0)*1000
            n  = len(r.data) if r.data else 0
            sb_log(ph, table, "DELETE", n, ms)
            return n
        except Exception as e:
            err(ph, f"delete-range {table}: {e}")
            return 0

    def select_ids(self, table, id_column, company_id):
        """SELECT одной колонки (altegio_*_id) WHERE company_id — для orphan detection."""
        try:
            t0 = time.monotonic()
            r = self.client.table(table).select(id_column).eq("company_id", company_id).execute()
            ms = (time.monotonic()-t0)*1000
            sb_log("orphan", table, "SELECT", len(r.data or []), ms)
            return r.data or []
        except Exception as e:
            warn("orphan", f"select_ids {table}.{id_column}: {e}"); return []

    def select_active_tx_ids(self, company_id, date_from, date_to_excl):
        """SELECT altegio_tx_id активных (is_deleted=false) транзакций компании
        в окне [date_from .. date_to_excl). Пагинация через .range() — окно может
        содержать >1000 строк у активного салона. `.order("altegio_tx_id")` даёт
        стабильный порядок между страницами: без него Postgres не гарантирует
        одинаковую сортировку и окна .range() могут пропустить/продублировать
        строки (дубли в set безвредны, пропуск → недосверка). Возвращает set(int)."""
        ids, offset, PAGE = set(), 0, 1000
        try:
            while True:
                t0 = time.monotonic()
                r = (self.client.table("b_transaction")
                     .select("altegio_tx_id")
                     .eq("company_id", company_id)
                     .eq("is_deleted", False)
                     .gte("tx_date", date_from)
                     .lt("tx_date", date_to_excl)
                     .order("altegio_tx_id")
                     .range(offset, offset + PAGE - 1)
                     .execute())
                rows = r.data or []
                ms = (time.monotonic()-t0)*1000
                sb_log("transactions", "b_transaction", "SELECT", len(rows), ms)
                for row in rows:
                    tid = safe_int(row.get("altegio_tx_id"))
                    if tid:
                        ids.add(tid)
                if len(rows) < PAGE:
                    break
                offset += PAGE
        except Exception as e:
            warn("transactions", f"select_active_tx_ids: {e}")
        return ids

    def select_tx_days(self, company_id, ids):
        """День каждой из перечисленных транзакций — {altegio_tx_id: 'YYYY-MM-DD'}.

        Нужен подтверждающему переспросу (см. _confirm_vanished_tx): отдельной ручки
        «одна транзакция по номеру» у Altegio нет вовсе, спросить можно только окном
        по дням, а день кандидата знаем только мы — в ответе окна его как раз и нет.
        Читаем НЕ фильтром по дате, а поимённо по номерам: кандидатов горстка, и
        второй раз пересчитывать окно незачем.

        Чанками по 500 — тот же потолок длины URL, что у soft_delete_tx. Номер, день
        которого прочитать не удалось (сбой чтения, пустой tx_date), в ответе просто
        отсутствует — переспрос сочтёт его неподтверждённым и гасить не станет."""
        out = {}
        ids = sorted(ids)
        for i in range(0, len(ids), 500):
            chunk = ids[i:i+500]
            t0 = time.monotonic()
            try:
                r = (self.client.table("b_transaction")
                     .select("altegio_tx_id,tx_date")
                     .eq("company_id", company_id)
                     .in_("altegio_tx_id", chunk)
                     .execute())
                rows = r.data or []
                ms = (time.monotonic()-t0)*1000
                sb_log("transactions", "b_transaction", "SELECT", len(rows), ms)
                for row in rows:
                    tid = safe_int(row.get("altegio_tx_id"))
                    day = str(row.get("tx_date") or "")[:10]
                    if tid and len(day) == 10:
                        out[tid] = day
            except Exception as e:
                warn("transactions", f"select_tx_days: {e}")
        return out

    def soft_delete_tx(self, ph, company_id, ids):
        """UPDATE b_transaction SET is_deleted=true WHERE company_id AND altegio_tx_id IN (ids).
        Чанками по 500. DRY_RUN — только лог, без записи. Возвращает число помеченных."""
        if not ids: return 0
        if DRY_RUN:
            dry_log(ph, f"SKIP UPDATE b_transaction is_deleted=true n={len(ids)} ids={sorted(ids)[:20]}")
            return 0
        ids = list(ids)
        total = 0
        for i in range(0, len(ids), 500):
            chunk = ids[i:i+500]
            t0 = time.monotonic()
            try:
                r = (self.client.table("b_transaction").update({"is_deleted": True})
                     .eq("company_id", company_id)
                     .in_("altegio_tx_id", chunk)
                     .execute())
                ms = (time.monotonic()-t0)*1000
                n = len(r.data) if r.data else 0; total += n
                sb_log(ph, "b_transaction", "UPDATE", n, ms)
            except Exception as e:
                err(ph, f"soft_delete_tx: {e}")
        return total

    def select_live_visit_days(self, ph, company_id, record_ids):
        """Записи компании из перечисленных номеров, у которых пометки удаления ещё нет.
        Возвращает ({altegio_record_id: 'YYYY-MM-DD'} — день записи, visit_date;
        число номеров, которые прочитать не удалось).

        Нужен ночному проходу удалённых записей прошедших дней (phase6c_deleted_past,
        ARCH-056 FR-20): гасится только строка, которая у нас есть и не помечена. Пометка
        удаления у b_visit по схеме допускает пустое значение — строка с пустой пометкой
        считается «не удалена» и в ответ попадает; отсеивается только явное true.

        Читаем поимённо по номерам, чанками по 500 — тот же потолок длины URL, что у
        select_tx_days. Сбой чтения куска — замечание, и номера этого куска в ответе
        отсутствуют: проход их не гасит, следующая ночь спросит заново. Их число идёт
        вторым значением — без него вызывающий не отличит «прочитано, гасить нечего»
        от «не прочитано»."""
        out = {}
        unread = 0
        ids = sorted(record_ids)
        for i in range(0, len(ids), 500):
            chunk = ids[i:i+500]
            t0 = time.monotonic()
            try:
                r = (self.client.table("b_visit")
                     .select("altegio_record_id,visit_date,is_deleted")
                     .eq("company_id", company_id)
                     .in_("altegio_record_id", chunk)
                     .execute())
                rows = r.data or []
                ms = (time.monotonic()-t0)*1000
                sb_log(ph, "b_visit", "SELECT", len(rows), ms)
                for row in rows:
                    if row.get("is_deleted") is True:
                        continue
                    rid = safe_int(row.get("altegio_record_id"))
                    if rid:
                        out[rid] = str(row.get("visit_date") or "")[:10]
            except Exception as e:
                unread += len(chunk)
                warn(ph, f"select_live_visit_days: {e}")
        return out, unread

    def soft_delete_visits(self, ph, company_id, record_ids):
        """UPDATE b_visit SET is_deleted=true WHERE company_id AND altegio_record_id IN (ids).
        Пишется одна пометка: остальные колонки строки, её услуги, товары и ресурсы не
        трогаются (ARCH-056 FR-20). Чанками по 500. DRY_RUN — только лог, без записи.
        Возвращает число помеченных."""
        if not record_ids: return 0
        if DRY_RUN:
            dry_log(ph, f"SKIP UPDATE b_visit is_deleted=true n={len(record_ids)} "
                        f"ids={sorted(record_ids)[:20]}")
            return 0
        ids = sorted(record_ids)
        total = 0
        for i in range(0, len(ids), 500):
            chunk = ids[i:i+500]
            t0 = time.monotonic()
            try:
                r = (self.client.table("b_visit").update({"is_deleted": True})
                     .eq("company_id", company_id)
                     .in_("altegio_record_id", chunk)
                     .execute())
                ms = (time.monotonic()-t0)*1000
                n = len(r.data) if r.data else 0; total += n
                sb_log(ph, "b_visit", "UPDATE", n, ms)
            except Exception as e:
                err(ph, f"soft_delete_visits: {e}")
        return total

    def select_active_ref_ids(self, table, id_col, company_id):
        """SELECT id_col живых (is_deleted=false) записей справочника компании.
        Параметризованный аналог select_active_tx_ids для сущностей ядра
        (услуги/категории/товары/мастера/клиенты) — движок сверки-по-отсутствию
        Block 4. Пагинация .range() + стабильный .order(id_col): справочник
        крупного салона (клиенты — тысячи строк) не влезает в один ответ, а без
        order окна .range() могут пропустить строку (пропуск → недосверка; дубль
        в set безвреден). Возвращает set(int)."""
        ids, offset, PAGE = set(), 0, 1000
        try:
            while True:
                t0 = time.monotonic()
                r = (self.client.table(table)
                     .select(id_col)
                     .eq("company_id", company_id)
                     .eq("is_deleted", False)
                     .order(id_col)
                     .range(offset, offset + PAGE - 1)
                     .execute())
                rows = r.data or []
                ms = (time.monotonic()-t0)*1000
                sb_log("reconcile", table, "SELECT", len(rows), ms)
                for row in rows:
                    rid = safe_int(row.get(id_col))
                    if rid:
                        ids.add(rid)
                if len(rows) < PAGE:
                    break
                offset += PAGE
        except Exception as e:
            warn("reconcile", f"select_active_ref_ids {table}.{id_col}: {e}")
        return ids

    def select_translations(self, table, id_col, company_id):
        """Непустые переводы салона у строк справочника: {номер Altegio: {iso: текст}}; None — чтение
        сорвалось. Листание — как у select_active_ref_ids."""
        out, offset, PAGE = {}, 0, 1000
        try:
            while True:
                t0 = time.monotonic()
                r = (self.client.table(table)
                     .select(f"{id_col},altegio_translations")
                     .eq("company_id", company_id)
                     .order(id_col)
                     .range(offset, offset + PAGE - 1)
                     .execute())
                rows = r.data or []
                sb_log("translations", table, "SELECT", len(rows), (time.monotonic()-t0)*1000)
                for row in rows:
                    rid, tr = safe_int(row.get(id_col)), row.get("altegio_translations")
                    if rid and isinstance(tr, dict) and tr:
                        out[rid] = tr
                if len(rows) < PAGE:
                    return out
                offset += PAGE
        except Exception as e:
            warn("translations", f"select_translations {table}: {e}")
            return None

    def soft_delete_ref(self, ph, table, id_col, company_id, ids):
        """UPDATE {table} SET is_deleted=true WHERE company_id AND id_col IN (ids).
        Параметризованный аналог soft_delete_tx. Чанками по 500, DRY_RUN — только
        лог. Обратимо: вернувшаяся в Altegio запись снимает флаг через UPSERT
        (is_deleted=false из payload/дефолта). Возвращает число помеченных."""
        if not ids: return 0
        if DRY_RUN:
            dry_log(ph, f"SKIP UPDATE {table} is_deleted=true n={len(ids)} ids={sorted(ids)[:20]}")
            return 0
        ids = list(ids)
        total = 0
        for i in range(0, len(ids), 500):
            chunk = ids[i:i+500]
            t0 = time.monotonic()
            try:
                r = (self.client.table(table).update({"is_deleted": True})
                     .eq("company_id", company_id)
                     .in_(id_col, chunk)
                     .execute())
                ms = (time.monotonic()-t0)*1000
                n = len(r.data) if r.data else 0; total += n
                sb_log(ph, table, "UPDATE", n, ms)
            except Exception as e:
                err(ph, f"soft_delete_ref {table}: {e}")
        return total

    def delete_company_data(self, ph, table, company_id):
        """DELETE всех данных компании — для CLEAR_TABLES."""
        if DRY_RUN:
            dry_log(ph, f"SKIP DELETE ALL {table} company_id={company_id}"); return 0
        t0 = time.monotonic()
        try:
            r  = self.client.table(table).delete().eq("company_id", company_id).execute()
            ms = (time.monotonic()-t0)*1000
            n  = len(r.data) if r.data else 0
            sb_log(ph, table, "DELETE ALL", n, ms); return n
        except Exception as e:
            err(ph, f"delete_company_data {table}: {e}"); return 0

# =============================================================================
# SYNC LOG
# =============================================================================

def _warn_bad_env():
    """Замечания о негодных значениях окружения — зовётся после сброса состояния
    салона, чтобы строка попала и в консоль, и в error_details его строки журнала."""
    if _ORDER_KIND_REQUESTED and _ORDER_KIND_REQUESTED not in ORDER_KINDS:
        warn("main", f"SYNC_ORDER_KIND={_ORDER_KIND_REQUESTED!r} не из закрытого списка "
                     f"{'/'.join(ORDER_KINDS)} — цель поставлена по режиму работы: "
                     f"{ORDER_KIND}")
    if _INITIAL_ORDER_REFUSAL:
        warn("main", f"SYNC_ORDER_KIND='initial' не принят: {_INITIAL_ORDER_REFUSAL} — "
                     f"первичной считается только прогон одного названного салона "
                     f"с названным началом срока; цель поставлена по режиму работы: "
                     f"{ORDER_KIND}")
    if _API_PAUSE_BAD:
        warn("main", f"API_PAUSE_SEC={_API_PAUSE_REQUESTED!r} не годится (нужно "
                     f"положительное число секунд) — взято умолчание {API_PAUSE_DEFAULT}")


def _sync_log_insert(sb, row):
    """Вставка строки журнала с целью заказа (order_kind).

    Код загрузчика приезжает на площадку из ветки раньше или позже патча базы: в день
    выпуска он может встретить базу, где колонки order_kind ещё нет. Надстройка на
    незнакомую колонку отвечает отказом всей вставки, и без повтора прогон остался бы
    без строки журнала вовсе. Поэтому отказ, назвавший колонку, даёт повтор вставки
    без поля и замечание: строка без пометки значит «не первичная», то есть цена —
    лишняя загрузка, а не ложное «загружено». Любой другой отказ уходит вызывающему
    как раньше — повтор по нему мог бы задвоить строку."""
    try:
        return sb.client.table("b_sync_log").insert({**row, "order_kind": ORDER_KIND}).execute()
    except Exception as e:
        if "order_kind" not in str(e):
            raise
        warn("synclog", f"b_sync_log не принял колонку order_kind — строка пишется без "
                        f"цели заказа ({ORDER_KIND}); патч базы с колонкой не применён? {e}")
    return sb.client.table("b_sync_log").insert(row).execute()


def sync_log_init(sb, company_id):
    global _SYNC_LOG_ID
    if DRY_RUN: return None
    sync_type = "fast" if SYNC_MODE == "fast" else "sync"
    initial_groups = _init_phase_groups()
    try:
        r = _sync_log_insert(sb, {
            "company_id":   company_id, "sync_type": sync_type,
            "date_from":    DATE_FROM or None, "date_to": DATE_TO or None,
            "started_at":   now_iso(), "status": "running",
            "triggered_by": "github_actions" if GH_RUN_ID else "manual",
            "run_id":       GH_RUN_ID or None, "dry_run": DRY_RUN,
            "phase_stats":  initial_groups,
        })
        if r.data:
            sid = r.data[0]["sync_id"]; _SYNC_LOG_ID = sid
            ok("synclog", f"b_sync_log #{sid} создан"); return sid
    except Exception as e:
        warn("synclog", f"Не удалось создать запись: {e}")
    return None

def log_digest(limit=4000):
    """Тексты ошибок, замечаний и уведомлений одной строкой — чтобы они были видны
    в админке, а не только в логах сборки GitHub Actions. Порядок — по убыванию
    серьёзности: при status='failed' администратор должен видеть причину, а не
    безобидное замечание, и тем более не уведомление «данных нет». Обрезка по limit
    помечается явно — у крупного салона строк могут быть тысячи."""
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

def _stats_error_digest():
    """Итог по фазам для случая, когда счётчик ошибок ненулевой, а строк нет.

    У ошибок два разных источника: err() пишет строку в _LOG, а неразобранные
    записи копятся молча в STATS по фазам — и попадают в errors_count, минуя
    журнал уровней. На боевой так вышло 114 прогонов, которые честно сказали
    «здесь были ошибки» и ни слова о том, какие. Эта строка делает число
    объяснимым, не заводя новых полей."""
    parts = [f"{ph}: не разобрано {s['errors']}"
             for ph, s in STATS.d.items() if isinstance(s, dict) and s.get("errors")]
    if not parts:
        return None
    return "[ERR]  сводка по фазам: " + ", ".join(parts)


def sync_log_finish(sb, sync_id):
    if DRY_RUN or sync_id is None: return
    try:
        total = dict(fetched=0,upserted=0,skipped=0,errors=0)
        for s in STATS.d.values():
            for k in total: total[k] += s[k]
        # Замечания (WARN) НЕ делают прогон неуспешным. Пустой каталог товаров и
        # отсутствие транзакций — норма для нового салона, а статус "partial"
        # блокировал финализацию онбординга: pollPendingFinalizations ищет только
        # status='success', из-за чего салон не получал подписки Altegio и не мог
        # войти в систему. Провал — только ошибка; замечания копятся в error_details.
        status = "failed" if total["errors"]>0 or _ERRORS>0 else "success"
        # Текст прогона: журнал уровней плюс сводка по фазам, если счётчик ошибок
        # ненулевой, а строки [ERR] в журнале нет (см. _stats_error_digest).
        # Проверять на «текст пуст целиком» недостаточно: одного уведомления
        # «данных нет» хватило бы, чтобы ошибки снова остались без объяснения.
        details = log_digest()
        if total["errors"] + _ERRORS > 0 and "[ERR]" not in (details or ""):
            summary = _stats_error_digest()
            if summary:
                details = f"{summary}\n{details}" if details else summary
        sb.client.table("b_sync_log").update({
            "finished_at": now_iso(), "status": status,
            "records_fetched":  total["fetched"],   "records_upserted": total["upserted"],
            "records_skipped":  total["skipped"],   "errors_count":     total["errors"]+_ERRORS,
            "warnings_count":   _WARNINGS,          "phase_stats":      {**_PHASE_GROUPS},
            "error_details":    details,
        }).eq("sync_id", sync_id).execute()
        ok("synclog", f"b_sync_log #{sync_id} → {status}")
    except Exception as e:
        warn("synclog", f"Не удалось обновить: {e}")

def _init_phase_groups():
    """Инициализирует структуру 6 групп для phase_stats."""
    global _PHASE_GROUPS
    _PHASE_GROUPS = {
        "connected":  {"status": "pending"},
        "clients":    {"status": "pending"},
        "visits":     {"status": "pending"},
        "financials": {"status": "pending"},
        "references": {"status": "pending"},
        "metrics":    {"status": "pending"},
    }
    return _PHASE_GROUPS

def _sync_log_update_group(sb, sync_id, group_name, status, count=None):
    """Обновляет статус одной группы в phase_stats (live-прогресс для фронта).
    group_name: connected | clients | employees | visits | financials | references | metrics
    status: pending | running | done
    count: кол-во обработанных записей (опционально, для done)
    """
    global _PHASE_GROUPS
    if DRY_RUN or sync_id is None:
        return
    group = {"status": status}
    if count is not None:
        group["count"] = count
    _PHASE_GROUPS[group_name] = group
    try:
        total = dict(fetched=0, upserted=0, skipped=0, errors=0)
        for s in STATS.d.values():
            if isinstance(s, dict):
                for k in total:
                    total[k] += s.get(k, 0)
        sb.client.table("b_sync_log").update({
            "phase_stats": {**_PHASE_GROUPS},
            "records_fetched": total["fetched"],
            "records_upserted": total["upserted"],
        }).eq("sync_id", sync_id).execute()
    except Exception as e:
        warn("synclog", f"update_group {group_name}: {e}")

def _set_progress_group(group_name, sb=None):
    """Устанавливает текущую группу для live-прогресса и сбрасывает счётчик."""
    global _CURRENT_GROUP, _PROGRESS_SB, _GROUP_UPSERTED, _PROGRESS_LAST_T
    _CURRENT_GROUP = group_name
    _GROUP_UPSERTED = 0
    _PROGRESS_LAST_T = 0.0
    if sb is not None:
        _PROGRESS_SB = sb

def _progress_tick(batch_n=0):
    """Обновляет count текущей группы в phase_stats (throttle 5 сек).
    batch_n — кол-во записей в только что обработанном батче.
    Вызывается из upsert_batch/insert_batch после каждого батча."""
    global _PROGRESS_LAST_T, _GROUP_UPSERTED
    _GROUP_UPSERTED += batch_n
    if _CURRENT_GROUP is None or _PROGRESS_SB is None or DRY_RUN:
        return
    if _SYNC_LOG_ID is None:
        return
    now = time.monotonic()
    if now - _PROGRESS_LAST_T < _PROGRESS_THROTTLE:
        return
    _PROGRESS_LAST_T = now
    group = _PHASE_GROUPS.get(_CURRENT_GROUP, {})
    group["count"] = _GROUP_UPSERTED
    _PHASE_GROUPS[_CURRENT_GROUP] = group
    try:
        _PROGRESS_SB.client.table("b_sync_log").update({
            "phase_stats": {**_PHASE_GROUPS},
        }).eq("sync_id", _SYNC_LOG_ID).execute()
    except Exception:
        pass

_ERROR_DETAILS_LIMIT = 4000   # домашняя мерка длины, НЕ ограничение базы: колонка
                              # b_sync_log.error_details объявлена text и предела не имеет
                              # (scripts/schema_tables.sql). Число унаследовано от
                              # log_digest(limit=4000) и прежней обрезки траектории.
_CRASH_TB_FLOOR      = 2000   # сколько знаков траектории защищено от вытеснения

def _crash_details(tb, limit=_ERROR_DETAILS_LIMIT, tb_floor=_CRASH_TB_FLOOR):
    """Текст error_details при падении прогона: траектория исключения ПЛЮС всё, что
    прогон успел записать в журнал уровней (ERR/WARN/NOTE).

    ЗАЧЕМ. Прежде здесь стояло error_details = tb[:4000] — траектория ЗАМЕСТО
    накопленного. Прогон пишет след своих решений по ходу, а в базу этот след
    попадает только на выходе, в sync_log_finish. Любое исключение в фазах ПОСЛЕ той,
    что оставила след, уводило в эту функцию, и след затирался целиком. Больнее всего
    это било по сверке-по-отсутствию (фаза 9): платежи уже погашены в базе, а
    поимённого объяснения, куда они делись, не остаётся нигде, кроме консоли прогона —
    ровно тот пробел, который серия revenue_cash_reconcile и закрывала. Лечение
    выбрано здесь, а не отдельной записью следа сразу после гашения, потому что
    отдельная запись всё равно была бы затёрта этим update — и потому что теряется
    не только след гашений, а все замечания прогона разом.

    ПОРЯДОК И КВОТА. Траектория идёт первой: при падении причина нужнее всего. Ей
    гарантирован пол в tb_floor знаков, чтобы длинный журнал не вытеснил её целиком;
    журналу достаётся остаток общего потолка. Журнал пуст — поле остаётся одной
    траекторией, обрезанной по прежней мерке. Итог режется по limit в любом случае:
    log_digest() к своей обрезке добавляет пометку и на пару десятков знаков потолок
    перешагнуть может."""
    tb = tb or ""
    digest = log_digest(limit=limit)
    if not digest:
        return tb[:limit]
    tb_part = tb[:max(tb_floor, limit - len(digest) - 1)]
    rest = limit - len(tb_part) - 1
    tail = log_digest(limit=rest) if rest > 0 else None
    if not tail:
        return tb_part[:limit]
    out = f"{tb_part}\n{tail}" if tb_part else tail
    return out[:limit]

def sync_log_error(sb, sync_id, tb):
    if DRY_RUN or sync_id is None: return
    try:
        sb.client.table("b_sync_log").update({
            "finished_at": now_iso(), "status": "failed",
            "error_details": _crash_details(tb),
        }).eq("sync_id", sync_id).execute()
    except Exception: pass

def get_last_sync(sb, company_id):
    try:
        r = (sb.client.table("b_sync_log").select("finished_at")
             .eq("company_id", company_id).eq("sync_type","sync")
             .in_("status",["success","partial"])
             .order("finished_at", desc=True).limit(1).execute())
        if r.data:
            ts = r.data[0].get("finished_at")
            if ts: info("synclog", f"Последний sync: {ts}"); return ts
    except Exception as e:
        warn("synclog", f"Не удалось прочитать b_sync_log: {e}")
    return None

def get_last_sync_any(sb, company_id):
    """Последний успешный sync любого типа (fast или sync) — для mode=fast."""
    try:
        r = (sb.client.table("b_sync_log").select("finished_at")
             .eq("company_id", company_id)
             .in_("sync_type", ["sync", "fast"])
             .in_("status", ["success", "partial"])
             .order("finished_at", desc=True).limit(1).execute())
        if r.data:
            ts = r.data[0].get("finished_at")
            if ts: info("synclog", f"Последний fast/sync: {ts}"); return ts
    except Exception as e:
        warn("synclog", f"Не удалось прочитать b_sync_log (any): {e}")
    return None

def resolve_dates(sb, company_id):
    global DATE_FROM, DATE_TO, _LAST_SYNC_AT
    today = datetime.date.today()
    if not DATE_TO: DATE_TO = today.strftime("%Y-%m-%d")
    if not DATE_FROM:
        overlap_days = 1 if SYNC_MODE == "fast" else 2
        if SYNC_MODE == "fast":
            last_ts = get_last_sync_any(sb, company_id)
        else:
            last_ts = get_last_sync(sb, company_id)
        if last_ts:
            _LAST_SYNC_AT = last_ts
            try:
                last_date = datetime.date.fromisoformat(last_ts[:10])
                DATE_FROM = (last_date - datetime.timedelta(days=overlap_days)).strftime("%Y-%m-%d")
            except ValueError:
                DATE_FROM = (today - datetime.timedelta(days=3)).strftime("%Y-%m-%d")
        else:
            DATE_FROM = (today - datetime.timedelta(days=3)).strftime("%Y-%m-%d")
            info("synclog","Первый запуск: DATE_FROM = 3 дня назад")
    ok("synclog", f"Период: {DATE_FROM} → {DATE_TO}  (mode={SYNC_MODE})")

# =============================================================================
# PHASES
# =============================================================================

def phase0_preflight(api, sb):
    log_phase(0,"Preflight — проверка окружения")
    # Supabase
    if SB_URL: ok("preflight", "SUPABASE_URL задан" if etl_debug_log.is_quiet() else f"SUPABASE_URL = {SB_URL[:35]}***")
    else: err("preflight", "SUPABASE_URL — НЕ ЗАДАН"); return False
    if SB_KEY: ok("preflight", "SUPABASE_KEY задан" if etl_debug_log.is_quiet() else f"SUPABASE_KEY = {SB_KEY[:6]}***")
    else: err("preflight", "SUPABASE_KEY — НЕ ЗАДАН"); return False
    # Altegio API
    code, body, ms = api.get(f"/company/{api.cid}")
    api_log("preflight", f"/company/{api.cid}", code, 1, ms)
    if code != 200 or not body.get("success"):
        warn("preflight", f"Altegio API недоступен для компании {api.cid}: HTTP {code}"); return False
    ok("preflight", f"Altegio OK  компания={body.get('data',{}).get('title','?')!r}")
    return sb.ping()

def phase1_company(api, sb):
    log_phase(1,"Компания → b_company")
    code, body, ms = api.get(f"/company/{api.cid}")
    api_log("company", f"/company/{api.cid}", code, 1, ms)
    if code != 200 or not body.get("success"): err("company",f"Ошибка: {code}"); return None
    d = body.get("data", {})
    # ARCH-023 FR-13/FR-14: timezone_name и country из raw_data
    raw_tz = _validate_timezone(safe_str(d.get("timezone_name"), 64))
    raw_country = safe_str(d.get("country"), 100)
    if d and not raw_tz and d.get("timezone_name"):
        warn("company", f"invalid timezone_name for company: '{d.get('timezone_name')}'")
    # raw_data_sunset B4: профиль салона из Altegio в колонки (решение 1.2).
    # График — строкой как есть (решение 2.1): Altegio отдаёт человекочитаемую
    # подпись, не структуру по дням. phones — массив как есть (jsonb).
    # Параллельно ручному b_company_settings.branding (UI/шаблоны не трогаем).
    raw_phones = d.get("phones")
    row = {
        "altegio_company_id": safe_int(d.get("id")),
        "title":    safe_str(d.get("title"),255) or "Unknown",
        "city":     safe_str(d.get("city"),100),
        "country":  raw_country,
        "currency": currency_from_altegio(safe_str(d.get("currency_short_title"), 32)),
        "schedule_text":  safe_str(d.get("schedule"), 1000),
        "address":        safe_str(d.get("address"), 1000),
        "zip":            safe_str(d.get("zip"), 20),
        "coordinate_lat": safe_float(d.get("coordinate_lat"), None),
        "coordinate_lon": safe_float(d.get("coordinate_lon"), None),
        "phone":          safe_str(d.get("phone"), 32),
        "phones":         raw_phones if isinstance(raw_phones, list) else None,
        "email":          safe_str(d.get("email"), 255),
        "site":           safe_str(d.get("site"), 1000),
        "is_active": True, "synced_at": now_iso(), "raw_data": d,
    }
    # Страна (разовая задача вне серии, ответ владельца 31 от 2026-12-16 на находку 1 исследования
    # «Языки двумя корзинами»): пишется, только если Altegio её прислал. Пустой или пробельный ответ
    # заполненную страну не затирает — поле убирается из записи, и запись поверх его не трогает;
    # другая непустая страна ложится, как прежде. Прочтённость прежней строки тут не нужна: решает
    # один ответ Altegio.
    if raw_country is None:
        row.pop("country", None)
    # Язык салона загрузка не пишет никогда (ARCH-102 FR-37): его ставит заведение салона
    # (`pickLanguage`, `shared/types/tenant-init.ts`), дальше — сам салон. Строку, которую завела бы сама
    # загрузка (ручной запуск по салону без записи у нас), база ставит на своё умолчание `ru`.
    # Защита пользовательских полей от перезаписи ETL'ом:
    # timezone — пользовательская настройка SalonBI (владелец выбирает в онбординге /
    # настройках), а не данные Altegio. Пишем его только при ПЕРВОМ запуске (когда в БД
    # сейчас NULL). Если значение уже задано — оставляем как есть, даже если
    # _validate_timezone(altegio_tz) рассчитал другое.
    # Долгосрочное решение — вынос в satellite b_company_settings
    # (parked_company_user_fields_satellite). См. также серию
    # prod_default_language_reverts_to_en (12.05.2026, авария на боевой, затронут один из наших салонов).
    # Прежняя строка не прочиталась — что в ней поставлено, неизвестно: пояс и валюту этим проходом не пишем
    # вовсе (решение владельца 11 от 2026-12-13, вопрос о сбое чтения). Не пишем и ответ Altegio: по прошлому знаку
    # из него следующий проход отличает поставленное рукой, и новый знак при старом поле сбил бы это сравнение.
    existing, read_ok = sb.select_one("b_company", "altegio_company_id", safe_int(d.get("id")), with_status=True)
    existing_tz = existing.get("timezone") if existing else None
    if read_ok and existing_tz is None and raw_tz is not None:
        row["timezone"] = raw_tz
    # Валюта (серия data_altegio, блок 4; ответ владельца 11 открытия серии; серия salon_currency, блок 1.1):
    # правка рукой не затирается без нового поля. Рукой правлено только то поле, что разошлось с тем, что
    # выгрузка записала бы по ПРОШЛОМУ знаку Altegio, — и только если первая загрузка из Altegio уже была: признак — ключ `id` в сохранённом ответе о салоне. У салона, заведённого с сайта
    # или из витрины, `raw_data` — только title, country, timezone_name (`server/services/altegio-auth.ts`):
    # правки нет, поле пишется. Пустое поле — тоже не правка. Сравнение — через таблицу знаков.
    # Код, поставленный доводкой по стране, держится этим же правилом: он расходится с неопознанным знаком.
    altegio_sign = safe_str(d.get("currency_short_title"), 32)
    if not read_ok:
        row.pop("currency", None)
        row.pop("raw_data", None)
        warn("company", "прежняя строка салона не прочиталась — пояс, валюта и ответ Altegio не пишутся")
    existing_currency = (existing.get("currency") or "").strip() if existing is not None else ""
    if existing_currency:
        prev_raw = existing.get("raw_data") if isinstance(existing.get("raw_data"), dict) else {}
        if "id" in prev_raw:
            prev_sign = safe_str(prev_raw.get("currency_short_title"), 32)
            if not same_currency(existing_currency, currency_from_altegio(prev_sign)):
                row.pop("currency", None)
                info("company", f"валюта поставлена не выгрузкой ({existing_currency!r}) — выгрузка её не трогает")
    if "currency" in row and currency_code_of(row["currency"]) is None:
        warn("company", f"знак валюты Altegio {altegio_sign!r} не опознан — код ставит доводка подключения "
                        f"по стране салона, страны нет — суперадмин в карточке салона")
    n = sb.upsert_batch("company","b_company",[row], on_conflict="altegio_company_id")
    STATS.add("company", fetched=1, upserted=n)
    rec = sb.select_one("b_company","altegio_company_id", row["altegio_company_id"])
    if rec:
        api.salon_lang = salon_language(rec.get("default_language"))
        if not api.salon_lang:
            warn("company", "основной язык салона не прочитан — названия услуг читаются без языка, "
                            "Altegio может прислать перевод вместо названия")
        cpk = rec["company_id"]; ok("company", f"company_id = {cpk}"); return cpk
    return 0 if DRY_RUN else None

CLEARABLE_TABLES = [
    "b_visit_goods","b_visit_service","b_visit",
    "b_transaction",
    "b_client_metrics","b_client","b_product","b_product_category",
    "b_service","b_service_category","b_employee",
    "b_account",
    # patch_08
    "b_review",
    "b_storage_transaction",
    "b_staff_schedule",
    "b_client_loyalty",
]

def phase1b_clear(sb, cpk):
    log_phase("1b",f"⚠️  CLEAR TABLES — удаляем данные company_id={cpk}")
    for table in CLEARABLE_TABLES:
        sb.delete_company_data("clear", table, cpk)
    ok("clear","Таблицы очищены")

# =============================================================================
# UNIFIED DELETE-RECONCILE ENGINE — конфиг выгрузки сущностей ядра
# Одна строка = одна сущность, по которой отслеживаем жёсткое удаление в Altegio.
# fetch_mode диктует стратегию полноты (full_get|paged); диспетчер
# Altegio.fetch_complete_list(cfg) и сверка reconcile_vanished(cfg) (Block 4) —
# ОБЩИЕ для всех. Новая сущность (ресурсы/склады/счета) = добавить строку, без
# нового кода. id_col/conflict_key/table — для сверки-по-отсутствию в Block 4.
# total_key из живой пробы 06-18 (тестовый салон): услуги/категории услуг — total_count;
# мастера/категории товаров — count. Клиенты и товары — настоящая пагинация, но итог
# в meta есть только у клиентов: живая проба 2026-08-30 (один из наших салонов) — GET /clients
# отдаёт meta {"page": 1, "total_count": 2458}, GET /goods отдаёт meta пустым массивом.
# Поэтому у клиентов total_key=total_count (полнота доказывается сверкой с итогом),
# у товаров total_key=None (доказывать нечем, полнота — по чистому выходу пагинации).
# salon_lang=True — список читается на основном языке салона: с 10.12.2026 Altegio на запрос без
# языка отдаёт вместо названия услуги и категории её английский перевод.
# =============================================================================
ENTITY_FETCH = {
    "clients": {
        "entity": "clients", "table": "b_client", "endpoint": "/clients/{cid}",
        "id_col": "altegio_client_id", "conflict_key": "altegio_client_id,company_id",
        "fetch_mode": "paged", "total_key": "total_count"},
    "employees": {
        "entity": "employees", "table": "b_employee", "endpoint": "/company/{cid}/staff",
        "id_col": "altegio_staff_id", "conflict_key": "altegio_staff_id,company_id",
        "fetch_mode": "full_get", "total_key": "count"},
    "service_categories": {
        "entity": "categories", "table": "b_service_category",
        "endpoint": "/company/{cid}/service_categories",
        "id_col": "altegio_category_id", "conflict_key": "altegio_category_id,company_id",
        "fetch_mode": "full_get", "total_key": "total_count", "salon_lang": True},
    "services": {
        "entity": "services", "table": "b_service", "endpoint": "/company/{cid}/services",
        "id_col": "altegio_service_id", "conflict_key": "altegio_service_id,company_id",
        "fetch_mode": "full_get", "total_key": "total_count", "salon_lang": True},
    # ВНИМАНИЕ Block 4: complete считается по КОРНЕВЫМ категориям (meta.count корня),
    # а в b_product_category пишется всё дерево (корни + children, см. phase7a). Перед
    # включением сверки-по-отсутствию для этой сущности подтвердить, что один GET
    # goods_categories/0 отдаёт полное дерево атомарно (иначе обрезанная ветвь children
    # внутри полного набора корней даст ложный complete=True → ложное удаление дочерних).
    "product_categories": {
        "entity": "product_categories", "table": "b_product_category",
        "endpoint": "/company/{cid}/goods_categories/0",
        "id_col": "altegio_category_id", "conflict_key": "altegio_category_id,company_id",
        "fetch_mode": "full_get", "total_key": "count"},
    "products": {
        "entity": "products", "table": "b_product", "endpoint": "/goods/{cid}",
        "id_col": "altegio_good_id", "conflict_key": "altegio_good_id,company_id",
        "fetch_mode": "paged", "total_key": None, "raw_id_key": "good_id"},
}

def reconcile_vanished(sb, cpk, cfg, seen_ids, complete):
    """Сверка-по-отсутствию для сущности ядра: помечает is_deleted=true записи,
    которые ЕСТЬ у нас живыми, но НЕ пришли в полной выгрузке Altegio (жёсткое
    удаление — запись исчезает из выгрузки, признака удаления в карточке нет).
    Универсальна: вся специфика сущности — в cfg (table/id_col). Параметризованный
    аналог reconcile-хвоста phase9 транзакций, но привязка к РЕЖИМУ (не к окну дат):
    у справочников окна нет, полнота гарантируется лишь в full.

    ТРИ ГАРДА (любой не выполнен → сверку пропускаем, НИЧЕГО не помечаем):
      1. SYNC_MODE == 'full'. В fast справочники грузятся ЛЕНИВО (orphan-only,
         только добавление), клиенты — инкрементально (changed_after). Список
         заведомо неполный → сверка приняла бы нетронутые записи за «исчезнувшие»
         = массовое ложное удаление. Гард ПЕРВЫЙ и жёсткий: complete=True в fast
         означает лишь «инкрементальная порция дочиталась чисто», НЕ «список полон».
      2. complete == True. Диспетчер fetch_complete_list доказал полноту выгрузки
         (meta-итог сошёлся / чистый выход пагинации). Оборванная/обрезанная
         выгрузка → complete=False → пропуск (иначе недополученное = «удалённое»).
      3. seen_ids непуст. Полная выгрузка, вернувшая 0 записей, сверку прекращает
         в любом случае: гасить по ней весь каталог опасно (красный флаг №1 —
         молчаливый массовый сбой); зеркало раннего return на пустых данных в
         phase9. Реально опустевший справочник догонит ручная чистка, не ночная
         сверка. А вот УРОВЕНЬ записи зависит от нашей стороны: пусто и у нас —
         норма нового салона (уведомление), есть живые записи — Altegio ответил
         пустотой на непустой справочник, аномалия ответа (замечание).

    Обратимость: вернувшаяся запись снимает is_deleted сама через UPSERT фазы."""
    ph = cfg["entity"]
    if SYNC_MODE != "full":
        info(ph, "reconcile: пропущен — режим не full (в fast список неполон)")
        return
    if not complete:
        info(ph, "reconcile: пропущен — выгрузка неполная (complete=False)")
        return
    our_ids  = sb.select_active_ref_ids(cfg["table"], cfg["id_col"], cpk)
    if not seen_ids:
        # Гард 3. Сверку прекращаем в обоих случаях, различается только уровень:
        # у нового салона справочник пуст с обеих сторон (уведомление), у живого
        # пустой ответ на непустой справочник — аномалия внешней стороны, и она
        # обязана быть видна в счётчике замечаний.
        if our_ids:
            warn(ph, f"reconcile: пропущен — полная выгрузка вернула 0 записей "
                     f"при {len(our_ids)} живых у нас (аномалия ответа; "
                     f"массовое гашение каталога заблокировано)")
        else:
            note(ph, "reconcile: пропущен — полная выгрузка вернула 0 записей, "
                     "живых записей у нас тоже не видно (норма для нового салона)")
        return
    vanished = our_ids - seen_ids
    stat     = f"{ph}_reconcile"
    if vanished:
        marked = sb.soft_delete_ref(ph, cfg["table"], cfg["id_col"], cpk, vanished)
        STATS.add(stat, fetched=len(our_ids), upserted=len(vanished))
        info(ph, f"reconcile: погашено {len(vanished)} «исчезнувших» из {cfg['table']} "
                 f"(проверено {len(our_ids)}, company={cpk}, "
                 f"{'DRY_RUN — без записи' if DRY_RUN else f'обновлено {marked}'})")
    else:
        STATS.add(stat, fetched=len(our_ids), upserted=0)
        ok(ph, f"reconcile: исчезнувших нет (проверено {len(our_ids)}, {cfg['table']}, company={cpk})")

def html_to_text(raw):
    """masters_content B2: HTML-описание мастера (raw_data.information) → простой
    текст для b_employee.altegio_description. Решение В1=1.1: снять теги,
    СОХРАНИТЬ переносы строк. Блочные границы и <br> → перевод строки ДО срезки
    тегов; прочие теги срезаются; HTML-сущности декодируются; пробелы внутри строки
    схлопываются; не больше одной пустой строки-разделителя. Пустой/мусорный вход → None."""
    if not raw:
        return None
    s = str(raw)
    s = re.sub(r'(?i)<\s*br\s*/?\s*>', '\n', s)
    s = re.sub(r'(?i)</\s*(p|div|li|ul|ol|h[1-6]|tr|table|blockquote|section|article)\s*>', '\n', s)
    s = re.sub(r'<[^>]+>', '', s)
    s = html.unescape(s)
    lines = [re.sub(r'[^\S\n]+', ' ', ln).strip() for ln in s.split('\n')]
    out, prev_blank = [], False
    for ln in lines:
        if ln:
            out.append(ln); prev_blank = False
        elif out and not prev_blank:
            out.append(''); prev_blank = True
    return '\n'.join(out).strip() or None

def phase2_employees(api, sb, cpk):
    log_phase(2,"Сотрудники → b_employee")
    data, complete = api.fetch_complete_list(ENTITY_FETCH["employees"])
    info("employees", f"Получено: {len(data)} (complete={complete} — основа сверки Block 4)")
    rows, skipped, seen_ids = [], 0, set()
    # masters_content B2: попутно собираем справочник должностей b_position
    # (raw_data.position.id+title) — дедуп по altegio_position_id в пределах прогона.
    pos_rows, seen_pos = [], set()
    pos_objs = []   # объекты должности, идущие в pos_rows (по одному на строку) — для описания должности
    for d in data:
        sid = safe_int(d.get("id"))
        if not sid: skipped+=1; continue
        seen_ids.add(sid)
        pos = d.get("position") or {}
        pos_dict = pos if isinstance(pos, dict) else {}
        # masters_content B2: связка мастер→должность + справочник b_position.
        # Только когда position — структурированный объект со стабильным id; кривой/
        # строковый/пустой position id даёт None (колонка nullable) и НЕ валит строку.
        pos_id = safe_int(pos_dict.get("id"))
        if pos_id and pos_id not in seen_pos:
            seen_pos.add(pos_id)
            pos_rows.append({"altegio_position_id":pos_id,"company_id":cpk,
                             "title":catalog_str(pos_dict.get("title"),255)})
            pos_objs.append(pos_dict)
        rows.append({"altegio_staff_id":sid,"company_id":cpk,
                     "name":catalog_str(d.get("name"),255),"specialization":catalog_str(d.get("specialization"),255),
                     "position":catalog_str(pos.get("title") if isinstance(pos,dict) else pos,100),
                     "altegio_position_id":pos_id,
                     "avatar_url":safe_str(d.get("avatar"),500),
                     "weight":safe_int(d.get("weight")),
                     # ARCH-090 FR-1, FR-2 (блок 1.1): поля мастера из ответа Altegio (не из базы). NULL — не
                     # загружено (ключа нет), '' — пусто у салона. email и phone нигде не печатаются (NFR-4).
                     "is_online":catalog_flag(d.get("is_online")),
                     "is_bookable":catalog_flag(d.get("is_bookable")),
                     "is_hidden":catalog_hidden(d.get("hidden")),
                     "altegio_description":catalog_altegio_description(d,"information",html_to_text),
                     "avatar_full_url":catalog_text_field(d.get("avatar_big"),500),
                     "email":catalog_contact(d,"email",255),
                     "phone":catalog_contact(d,"phone",100),
                     "is_active":not bool(d.get("fired",False)),
                     # ARCH-048 FR-25, решение владельца «Флаг удалён» 51: мастер, пришедший
                     # в ответе Altegio, жив. Без этой колонки UPSERT пометку не трогал, и
                     # вернувшийся мастер навсегда оставался «удалённым». Сверка-по-отсутствию
                     # ниже ставит true уже ПОСЛЕ записи — порядок «записать → сверка» прежний.
                     "is_deleted":False,
                     "raw_data":d})
    n = sb.upsert_batch("employees","b_employee",rows,on_conflict="altegio_staff_id,company_id")
    STATS.add("employees",fetched=len(data),upserted=n,skipped=skipped)
    ok("employees",f"b_employee: {n} из {len(data)}")
    # masters_content B2: справочник должностей (UPSERT id+title, DO UPDATE title).
    # Аддитивно ПОСЛЕ импорта мастеров; upsert_batch сам ловит сбой апсерта — он НЕ
    # валит уже выполненный импорт сотрудников.
    if pos_rows:
        # ARCH-090 FR-1 (блок 1.1): описание должности — position.description у мастера. Всё или
        # ничего (пачка записи заполняет недостающий столбец пустым): колонка входит в строки, только
        # если у каждого объекта должности, идущего в запись, ключ description есть. Опора «описание
        # должности есть в карточке мастера» не проверена (блок 1.0), её отсутствие — не сбой, а note.
        no_desc = sum(1 for o in pos_objs if "description" not in o)
        if no_desc:
            note("employees", f"ключа description нет у {no_desc} из {len(pos_objs)} должностей — "
                              f"altegio_description должностей в этом прогоне не пишется, прежнее остаётся")
        else:
            for prow, pobj in zip(pos_rows, pos_objs):
                prow["altegio_description"] = catalog_altegio_description(pobj, "description", html_to_text)
        sb.upsert_batch("employees","b_position",pos_rows,on_conflict="altegio_position_id,company_id")
        info("employees",f"b_position: {len(pos_rows)} должностей")
    # Описание мастера выгрузка пишет только в b_employee.altegio_description (выше); наш текст
    # b_employee_content.description выгрузка не засевает (ARCH-093 FR-22, серия multilang_catalogs).
    reconcile_vanished(sb, cpk, ENTITY_FETCH["employees"], seen_ids, complete)

def phase3_categories(api, sb, cpk):
    log_phase(3,"Категории услуг → b_service_category")
    # ARCH-090 FR-4 (блок 1.1): категории запрашиваются с переводами салона (include=translations).
    data, complete = api.fetch_complete_list(ENTITY_FETCH["service_categories"],
                                             extra_params={"include": "translations"})
    info("categories", f"Получено: {len(data)} (complete={complete})")
    rows, skipped, seen_ids = [], 0, set()
    # FR-3, FR-4: переводы — всё или ничего на прогон; None — колонки в строках нет.
    tr_langs = catalog_translations_langs("categories", "категории", "категорий", data, api)
    translations = (None if tr_langs is None else
                    catalog_keep_lost_translations("categories", api, sb, cpk, ENTITY_FETCH["service_categories"], data, tr_langs))
    for d in data:
        cid_val = safe_int(d.get("id") or d.get("category_id"))
        title   = catalog_str(d.get("title") or d.get("name"),255)
        if not cid_val: skipped+=1; continue
        # seen ДО проверки title: категория с пустым названием не пишется, но в
        # Altegio существует → в seen, иначе сверка ложно пометит её удалённой.
        seen_ids.add(cid_val)
        if not title: skipped+=1; continue
        # booking_services_catalog B1: вес сортировки категории из Altegio
        # (перетаскивание категорий салоном). Больший вес — выше, пустой — в конец.
        # Раньше поле выбрасывалось; raw_data у категорий не хранится, поэтому
        # порядок появляется только с этого прогона (backfill невозможен).
        row = {"altegio_category_id":cid_val,"company_id":cpk,"title":title,
               "weight":safe_int(d.get("weight")),
               # ARCH-090 FR-1, FR-2: название для онлайн-записи из Altegio ('' — пусто, None — ключа нет).
               "booking_title":catalog_altegio_title(d,"booking_title"),
               # webhook_kinds блок 2.3а (ответ владельца 11): категория, пришедшая
               # в ответе Altegio, жива — вернувшаяся снимает пометку «удалена» сама,
               # как мастер и услуга (фазы 2 и 4). Сверка-по-отсутствию ниже ставит
               # true уже ПОСЛЕ записи — порядок «записать → сверка» прежний.
               "is_deleted":False}
        # ARCH-090 FR-3, FR-4: переводы салона входят в строку у всех строк прогона или ни у одной.
        if translations is not None:
            row["altegio_translations"] = translations.get(cid_val, {})
        rows.append(row)
    n = sb.upsert_batch("categories","b_service_category",rows,on_conflict="altegio_category_id,company_id")
    STATS.add("categories",fetched=len(data),upserted=n,skipped=skipped)
    ok("categories",f"b_service_category: {n}")
    reconcile_vanished(sb, cpk, ENTITY_FETCH["service_categories"], seen_ids, complete)

def _filter_protected_manual(sb, table, rows, conflict_keys):
    """Исключает из батча перед UPSERT строки, помеченные в БД source='manual'
    (созданы/отредактированы вручную в SalonBI). Реимпорт из Altegio не должен
    затирать ручные правки обратно в 'seed' — это инвариант подготовки зеркал к
    отвязке от Altegio (серия data_editor_resources, Block 2). Механика — по
    образцу _sync_extra_contacts: вычитать существующие manual-строки по
    conflict-ключу и отбросить совпадения из батча.

    conflict_keys — набор колонок UNIQUE-ключа зеркала (тот же, что в on_conflict).
    Fail-open: при сбое выборки фильтр не применяется (реимпорт идёт как раньше),
    оставляя след через warn(). manual-строк в норме немного, повторный промах
    защиты восстановим следующим прогоном."""
    if not rows:
        return rows
    company_ids = {r.get("company_id") for r in rows if r.get("company_id")}
    if not company_ids:
        return rows
    protected: set = set()
    for cpk in company_ids:
        try:
            r = (sb.client.table(table)
                 .select(",".join(conflict_keys))
                 .eq("company_id", cpk)
                 .eq("source", "manual")
                 .execute())
            for row in (r.data or []):
                protected.add(tuple(row.get(k) for k in conflict_keys))
        except Exception as e:
            warn("manual_guard", f"select manual {table}: {e}")
            return rows  # fail-open: не фильтруем при сбое
    if not protected:
        return rows
    return [r for r in rows if tuple(r.get(k) for k in conflict_keys) not in protected]

def _link_ids(raw):
    """Номера связанных сущностей из списка услуги общего ответа (staff[] или resources[]):
    элемент — объект {id, …} или голое число, как в развороте фазы услуг. Списка нет — None
    (список не пришёл). Хоть один элемент не разобрался — тоже None: кого он называет,
    неизвестно, и снимать связи такой услуги нельзя."""
    if not isinstance(raw, list):
        return None
    out = set()
    for el in raw:
        i = safe_int(el.get("id")) if isinstance(el, dict) else safe_int(el)
        if not i:
            return None
        out.add(i)
    return out

def _read_pages(query, *order_cols):
    """Все строки выборки: листание по 1000 с устойчивым порядком. query() отдаёт новую цепочку
    запроса; сбой чтения — исключение наружу."""
    rows, offset, PAGE = [], 0, 1000
    while True:
        q = query()
        for col in order_cols:
            q = q.order(col)
        got = q.range(offset, offset + PAGE - 1).execute().data or []
        rows.extend(got)
        if len(got) < PAGE:
            return rows
        offset += PAGE

def _category_map(ph, sb, table, cpk):
    """Карта altegio_category_id → наш category_id. None — чтение сорвалось: тогда ключ category_id
    не кладётся ни в одну строку прогона (пачка записи заполняет недостающий столбец пустым — у всех
    строк или ни у одной), прежний раздел остаётся."""
    try:
        rows = _read_pages(lambda: sb.client.from_(table).select("altegio_category_id,category_id")
                           .eq("company_id", cpk), "altegio_category_id")
    except Exception as e:
        warn(ph, f"{table}: карта разделов не прочиталась — category_id в этом прогоне не пишется, "
                 f"прежний раздел остаётся: {e}")
        return None
    return {r["altegio_category_id"]: r["category_id"] for r in rows}

def _prune_service_links(sb, cpk, table, other_col, listed, complete, write_ok=True):
    """Снимает связи услуги, которых больше нет у Altegio (серия data_altegio, блок 1,
    карточка 6N3): строки происхождения seed, чья пара отсутствует у услуги в общем ответе.
    listed — {номер услуги Altegio: множество номеров мастеров или ресурсов | None}.

    ГАРДЫ (любой не выполнен — не снимается НИЧЕГО):
      1. полный режим (SYNC_MODE == 'full') — в быстром справочники неполны;
      2. общий ответ полон (complete — meta-итог сошёлся);
      3. ответ непуст;
      4. запись связей поверх прошла без сбоя;
      5. наши связи прочитались целиком.
    Снимаются только услуги, пришедшие в ответе со списком (None — список не пришёл или
    не разобрался — услуга не трогается). Ручные строки (source='manual') не трогаются
    условием удаления. Живая проба 2026-11-22 на тестовом салоне разработки: общий ответ отдаёт мастеров
    и ресурсы так же полно, как карточка услуги, у скрытого мастера тоже
    (doc/series-debrief/data_altegio.md)."""
    ph = "services"
    if SYNC_MODE != "full":
        return
    if not complete:
        info(ph, f"{table}: снятие лишних связей пропущено — общий ответ неполон")
        return
    listed = {sid: v for sid, v in listed.items() if sid}
    if not listed:
        return
    if not write_ok:
        warn(ph, f"{table}: снятие лишних связей пропущено — запись связей прошла со сбоем")
        return
    ours, offset, PAGE = [], 0, 1000
    try:
        while True:
            r = (sb.client.table(table)
                 .select(f"altegio_service_id,{other_col}")
                 .eq("company_id", cpk)
                 .eq("source", "seed")
                 .order("altegio_service_id")
                 .order(other_col)
                 .range(offset, offset + PAGE - 1)
                 .execute())
            got = r.data or []
            ours.extend(got)
            if len(got) < PAGE:
                break
            offset += PAGE
    except Exception as e:
        warn(ph, f"{table}: снятие лишних связей пропущено — наши связи не прочитались: {e}")
        return
    stale: Dict[int, List[int]] = {}
    for row in ours:
        sid, oid = safe_int(row.get("altegio_service_id")), safe_int(row.get(other_col))
        have = listed.get(sid)
        if sid and oid and have is not None and oid not in have:
            stale.setdefault(sid, []).append(oid)
    total = sum(len(v) for v in stale.values())
    if not total:
        ok(ph, f"{table}: лишних связей нет (проверено {len(ours)}, company={cpk})")
        return
    if DRY_RUN:
        dry_log(ph, f"SKIP DELETE {table} лишних связей n={total}")
        return
    removed = 0
    for sid, oids in sorted(stale.items()):
        t0 = time.monotonic()
        try:
            r = (sb.client.table(table).delete()
                 .eq("company_id", cpk)
                 .eq("altegio_service_id", sid)
                 .eq("source", "seed")
                 .in_(other_col, sorted(oids))
                 .execute())
            n = len(r.data) if r.data else 0
            removed += n
            sb_log(ph, table, "DELETE", n, (time.monotonic()-t0)*1000)
        except Exception as e:
            err(ph, f"{table}: снятие лишних связей услуги {sid}: {e}")
    STATS.add(f"{table}_removed", fetched=len(ours), upserted=removed)
    info(ph, f"{table}: снято {removed} из {total} связей, которых нет у услуги в ответе "
             f"Altegio (проверено {len(ours)}, company={cpk})")


# Признак разметки HTML в тексте: настоящий тег — «<», имя латиницей, «>». Голые «<» и «>»
# обычного текста («до <18 лет», «<Акция>») тегом не считаются.
_HTML_TAG_RE = re.compile(r'<\s*/?\s*[A-Za-z][A-Za-z0-9]*(?:\s[^<>]*)?/?\s*>')

def service_comment_text(raw):
    """Текст описания услуги из поля comment Altegio — для b_service.altegio_description.
    Есть разметка HTML (настоящий тег) — простой текст той же чисткой, что описание мастера
    (html_to_text); тега нет — текст как есть, без пробелов по краям: чистка тегов срезала бы
    обычный текст между «<» и «>». Не строка или пусто → None. Многоязычный текст одним полем
    по языкам не делится (ответ владельца 11 от 2026-11-30) — ложится целиком."""
    if not isinstance(raw, str):
        return None
    if _HTML_TAG_RE.search(raw):
        return html_to_text(raw)
    return raw.strip() or None

def phase4_services(api, sb, cpk):
    log_phase(4,"Услуги → b_service")
    # ARCH-090 FR-4 (блок 1.1): услуги запрашиваются с переводами салона (include=translations).
    data, complete = api.fetch_complete_list(ENTITY_FETCH["services"],
                                             extra_params={"include": "translations"})
    info("services", f"Получено: {len(data)} (complete={complete})")
    rows, skipped, seen_ids = [], 0, set()
    # FR-3, FR-4: переводы — всё или ничего на прогон; None — колонки в строках нет.
    tr_langs = catalog_translations_langs("services", "услуги", "услуг", data, api)
    translations = (None if tr_langs is None else
                    catalog_keep_lost_translations("services", api, sb, cpk, ENTITY_FETCH["services"], data, tr_langs))
    # Карта altegio_category_id -> наш PK category_id (по образцу phase7_products).
    # b_service.category_id хранит НАШ PK b_service_category.category_id, а не сырой
    # altegio-id. phase3_categories наполняет b_service_category до этой фазы, поэтому
    # карта полная на момент апсерта услуг. Карта не прочиталась — см. _category_map.
    cat_map = _category_map("services", sb, "b_service_category", cpk)
    for d in data:
        sid = safe_int(d.get("id") or d.get("service_id"))
        if not sid: skipped+=1; continue
        seen_ids.add(sid)
        dur_sec = safe_int(d.get("seance_length") or d.get("duration") or d.get("step"))
        altegio_cat_id = safe_int(d.get("category_id"))
        row = {"altegio_service_id":sid,"company_id":cpk,
               "title":catalog_str(d.get("title"),255),
               # ARCH-090 FR-1, FR-2 (блок 1.1): поля услуги из ответа Altegio. '' — пусто у салона,
               # None — ключа в ответе нет (не загружено). Нынешний is_online ниже не тронут.
               "booking_title":catalog_altegio_title(d,"booking_title"),
               "print_title":catalog_altegio_title(d,"print_title"),
               "altegio_description":catalog_altegio_description(d,"comment",service_comment_text),
               "price_min":safe_float(d.get("price_min") or d.get("cost")),
               "price_max":safe_float(d.get("price_max") or d.get("cost")),
               "duration_minutes":dur_sec//60 if dur_sec else None,
               # booking_services_catalog B1: вес сортировки услуги из Altegio
               # (← raw_data.weight, нормализация в колонку). Больший вес — выше,
               # пустой — в конец. Читается в ORDER BY каталога услуг мастера.
               "weight":safe_int(d.get("weight")),
               "is_active":bool(d.get("is_active",d.get("active",True))),
               # service_card_editable B1: доступность услуги для онлайн-записи
               # из Altegio (read-only показ в карточке Data Editor).
               "is_online":bool(d.get("is_online",False)),
               # ARCH-048 FR-25, решение владельца «Флаг удалён» 51: услуга, пришедшая
               # в ответе Altegio, жива — вернувшаяся снимает пометку сама. Сверка-по-
               # отсутствию ниже ставит true после записи, как прежде.
               "is_deleted":False,
               "raw_data":d}
        if cat_map is not None:
            row["category_id"] = cat_map.get(altegio_cat_id) if altegio_cat_id else None
        # ARCH-090 FR-3, FR-4: переводы салона входят в строку у всех строк прогона или ни у одной
        # (пачка записи заполнила бы недостающий столбец пустым и стёрла бы прежнее).
        if translations is not None:
            row["altegio_translations"] = translations.get(sid, {})
        rows.append(row)
    n = sb.upsert_batch("services","b_service",rows,on_conflict="altegio_service_id,company_id")
    STATS.add("services",fetched=len(data),upserted=n,skipped=skipped)
    ok("services",f"b_service: {n}")
    # Описание услуги выгрузка пишет только в b_service.altegio_description (выше); наш текст
    # b_service_content.description выгрузка не засевает (ARCH-093 FR-22, серия multilang_catalogs).
    reconcile_vanished(sb, cpk, ENTITY_FETCH["services"], seen_ids, complete)

    # --- Разворот resources → b_service_resource (ARCH-028, TASK-004) ---
    sr_rows = []
    for d in data:
        sid = safe_int(d.get("id") or d.get("service_id"))
        if not sid: continue
        resources = d.get("resources")
        if not isinstance(resources, list): continue
        for res_raw in resources:
            res_id = safe_int(res_raw)
            if not res_id: continue
            sr_rows.append({
                "altegio_service_id":  sid,
                "altegio_resource_id": res_id,
                "company_id":          cpk,
                "source":              "seed",
                "updated_at":          now_iso(),
            })
    sr_rows = _filter_protected_manual(sb, "b_service_resource", sr_rows,
                                       ["altegio_service_id","altegio_resource_id","company_id"])
    n_sr, sr_ok = sb.upsert_batch("services", "b_service_resource", sr_rows,
                                  on_conflict="altegio_service_id,altegio_resource_id,company_id",
                                  with_status=True)
    STATS.add("service_resource", fetched=len(sr_rows), upserted=n_sr)
    ok("services", f"Связей услуга↔ресурс: {n_sr}")
    _prune_service_links(sb, cpk, "b_service_resource", "altegio_resource_id",
                         {safe_int(d.get("id") or d.get("service_id")): _link_ids(d.get("resources"))
                          for d in data}, complete, write_ok=sr_ok)

    # --- Разворот staff → b_staff_service (ARCH-028, TASK-004) ---
    # ARCH-031 TASK-003 (фикс staff_service_pricing Block 1):
    #   Персональная цена мастера за услугу приходит от Altegio внутри элемента
    #   staff[] полем price = объект {"min": N, "max": M} (сразу вилка), а НЕ в
    #   плоских price_min/price_max (их в payload нет). Читаем вложенный объект.
    ss_rows = []
    for d in data:
        sid = safe_int(d.get("id") or d.get("service_id"))
        if not sid: continue
        staff = d.get("staff")
        if not isinstance(staff, list): continue
        for staff_elem in staff:
            # CASE-паттерн: объект {"id": N, "price": {min,max}, ...} ИЛИ plain number N
            # service_duration_resolver Block 1: персональная длительность мастера
            #   приходит в том же элементе staff[] полем seance_length (секунды),
            #   ровно там же, откуда берём персональную цену. Храним в минутах
            #   (round сек/60), симметрично price_min/price_max. Потребитель —
            #   COALESCE(ss.seance_length_minutes, s.duration_minutes) (Block 2).
            if isinstance(staff_elem, dict):
                staff_id = safe_int(staff_elem.get("id"))
                price_obj = staff_elem.get("price")
                if isinstance(price_obj, dict):
                    pm_min = safe_float(price_obj.get("min"), None)
                    pm_max = safe_float(price_obj.get("max"), None)
                else:
                    pm_min = None
                    pm_max = None
                seance_sec = safe_int(staff_elem.get("seance_length"))
                sl_min = round(seance_sec / 60) if (seance_sec and seance_sec > 0) else None
            else:
                staff_id = safe_int(staff_elem)
                pm_min = None
                pm_max = None
                sl_min = None
            if not staff_id: continue
            # Цена связи «мастер — услуга» — зеркало Altegio, а не «не прислал — не
            # трогать»: элемент мастера объектом несёт ключ price всегда, у мастера без
            # личной цены — null (база разработки, два наших салона, 2026-11-26). Поэтому
            # строке из такого элемента поля цены ставятся всегда, пустые — пустыми, и
            # цену, убранную салоном в Altegio, Ами не назовёт — даже когда в порции
            # записи не осталось ни одной цены (до 2026-11-26 такая порция поля цены не
            # писала вовсе, и прежняя цена оставалась; карточка R37, ответы владельца
            # 12 и 11 от 2026-11-26). Элемент голым номером мастера (и объект без ключа
            # price) о цене не говорит ничего — ему ключ цены не ставится, но цена его
            # строки всё равно пишется пустой, если в той же порции есть строка из
            # элемента объектом с ключом price: порция
            # (SB.upsert_batch) пишет столбцы, которые есть хоть у одной её строки, а
            # недостающее заполняет пустым. Голых номеров в данных на 2026-11-26 нет.
            # Строки с source='manual' выгрузка не перезаписывает (_filter_protected_manual).
            row = {
                "altegio_staff_id":   staff_id,
                "altegio_service_id": sid,
                "company_id":         cpk,
                "source":             "seed",
                "updated_at":         now_iso(),
            }
            if isinstance(staff_elem, dict) and "price" in staff_elem:
                row["price_min"] = pm_min
                row["price_max"] = pm_max
            # Длительность — то же зеркало: элемент мастера объектом несёт seance_length
            # всегда, у мастера без личной длительности — длительность самой услуги (база
            # разработки, два наших салона, 2026-11-26: 462 элемента, все с числом больше
            # нуля). Ключ ставится при наличии поля, ноль и пустое пишутся пустым, и
            # потребитель берёт длительность услуги (COALESCE в server/services/); до
            # 2026-11-26 ключ ставился только при числе больше нуля (ответ владельца 11).
            if isinstance(staff_elem, dict) and "seance_length" in staff_elem:
                row["seance_length_minutes"] = sl_min
            ss_rows.append(row)
    ss_rows = _filter_protected_manual(sb, "b_staff_service", ss_rows,
                                       ["altegio_staff_id","altegio_service_id","company_id"])
    n_ss, ss_ok = sb.upsert_batch("services", "b_staff_service", ss_rows,
                                  on_conflict="altegio_staff_id,altegio_service_id,company_id",
                                  with_status=True)
    STATS.add("staff_service", fetched=len(ss_rows), upserted=n_ss)
    ok("services", f"Связей мастер↔услуга: {n_ss}")
    _prune_service_links(sb, cpk, "b_staff_service", "altegio_staff_id",
                         {safe_int(d.get("id") or d.get("service_id")): _link_ids(d.get("staff"))
                          for d in data}, complete, write_ok=ss_ok)

def _parse_client_row(d, cpk):
    """Нормализация одного клиента из API в строку b_client."""
    cid_val = safe_int(d.get("id"))
    if not cid_val: return None
    g_raw = d.get("sex") or d.get("gender") or 0
    if isinstance(g_raw, str):
        g = 1 if g_raw.lower() in ("male","м","муж") else 2 if g_raw.lower() in ("female","ж","жен") else 0
    else: g = safe_int(g_raw,0)
    return {"altegio_client_id":cid_val,"company_id":cpk,
            "phone":safe_str(d.get("phone"),30),"email":safe_str(d.get("email"),255),
            "name":safe_str(d.get("name"),255),
            # raw_data_sunset Block 5 (решение 1.3): нормализуем ТОЛЬКО фамилию
            # name_last из Altegio surname (last_name у Altegio всегда пуст).
            # name_first / отчество не трогаем; колонка name (имя) — как было.
            "name_last":safe_str(d.get("surname"),100),
            "birth_date":parse_date(d.get("birth_date")),
            "gender":g,"acquisition_channel":safe_str(d.get("source") or d.get("acquisition_channel"),100),
            # pain_fixes Block 4.3 (X22, ответы владельца 41 и 12): last_visit_date и total_visits
            # синхронизация больше не пишет — ключей в строке нет, и вставка с заменой эти колонки
            # у существующего клиента не трогает, новый получает умолчание таблицы. Хозяин обоих
            # полей — ночной расчёт (etl/b_calc_metrics.py, calc_metrics, фаза 8). Даты последнего
            # визита Altegio в выгрузке клиентов не присылает, прежде сюда шла дата правки карточки
            # (last_change_date) — выдуманный «последний визит». Число визитов Altegio (visits)
            # остаётся в raw_data: оттуда его берёт ночной расчёт для клиента, которого наша
            # история визитов не видит вовсе. Обработчик уведомлений о клиенте эти поля тоже
            # не пишет (server/services/webhook-inbound-client-handler.ts).
            "is_deleted":bool(d.get("is_deleted",False)),"raw_data":d,"synced_at":now_iso()}


# =============================================================================
# Block 2 серии client_contacts_multi:
# извлечение дополнительных контактов клиента (phone2 / custom_fields / phones)
# из payload Altegio и UPSERT в b_client_channel_link со source='altegio_mirror'.
# Защита: перезаписываются только строки source='altegio_mirror' и пустые строки истории
# WhatsApp (source='bailey' без клиента); все прочие защищены — устройство в _sync_extra_contacts.
#
# ЗЕРКАЛО: уведомление Altegio о клиенте раскладывает те же контакты сразу, не дожидаясь
# ночи, — server/services/webhook-inbound-client-handler.ts (pyPhoneUid,
# extractClientExtraContacts, writeClientExtraContactsInTx; пункт 5 шапки). Правится здесь
# _to_phone_uid, _extract_extra_contacts или защита в _sync_extra_contacts — правится и
# зеркало, тем же коммитом.
# =============================================================================

_PHONE_DIGITS_RE = re.compile(r"[^0-9]")
_PHONE_PLUS_DIGITS_RE = re.compile(r"[^+0-9]")
_RU_8_PREFIX_RE = re.compile(r"^8\d{10}$")


def _to_phone_uid(raw):
    """Каноничная digits-only форма телефона. Копия правила
    shared/utils/format-phone.ts:ru8to7 через shared/utils/phone-uid.ts:toPhoneUid:
    RU 8XXXXXXXXXX приводится к 7XXXXXXXXXX — только у номера без «+». Номер с «+»
    уже назвал код страны: номер вида «+NN NNN NNN NNN» остаётся цифрами с тем же кодом страны,
    а не становится российским (карточка 9RT, серия data_altegio блок 5). Хозяин правила — общий
    модуль номеров; правится он — правится эта копия и зеркало
    pyPhoneUid в server/services/webhook-inbound-client-handler.ts, тем же коммитом.
    Без замены RU-номер в формате "8..." живёт в БД отдельно от "+7..." и Meta
    возвращает checkNumber.exists=false на 8-форме — молчаливый fallback на SMS."""
    if raw is None:
        return ""
    s = str(raw)
    has_plus = _PHONE_PLUS_DIGITS_RE.sub("", s).startswith("+")
    digits = _PHONE_DIGITS_RE.sub("", s)
    if not has_plus and _RU_8_PREFIX_RE.match(digits):
        return "7" + digits[1:]
    return digits


def _extract_extra_contacts(d, client_pk, company_pk, primary_phone_uid):
    """Извлекает доп. контакты из payload клиента Altegio.
    Возвращает список dict под INSERT в b_client_channel_link.
    Пустые номера и совпадения с основным phone_normalized — пропускаются."""
    out = []
    seen = set()  # дедуп внутри одного клиента: (channel_type, channel_uid)

    def _add(channel_type, raw_value):
        uid = _to_phone_uid(raw_value)
        if not uid:
            return
        if uid == primary_phone_uid:
            return  # совпадает с основным телефоном — отдельной строкой не плодим
        # короткая локальная часть без кода страны: если хвост основного номера
        # совпадает с кандидатом — это тот же номер записанный без префикса
        # (пример: основной — NN плюс восемь цифр, в Altegio — те же восемь цифр → пропустить).
        if (
            7 <= len(uid) <= 9
            and primary_phone_uid
            and len(primary_phone_uid) >= 10
            and primary_phone_uid.endswith(uid)
        ):
            return
        key = (channel_type, uid)
        if key in seen:
            return
        seen.add(key)
        out.append({
            "company_id": company_pk,
            "client_id": client_pk,
            "channel_type": channel_type,
            "channel_uid": uid,
            "source": "altegio_mirror",
            "last_error_code": None,
            "last_error_at": None,
        })

    # Доп. телефон из штатных полей Altegio
    for k in ("phone2", "additional_phone", "phone_2"):
        v = d.get(k)
        if v:
            _add("phone", v)

    # Массив телефонов (если поле есть)
    phones = d.get("phones")
    if isinstance(phones, list):
        for p in phones:
            if isinstance(p, dict):
                v = p.get("phone") or p.get("number") or p.get("value")
                if v:
                    _add("phone", v)
            elif isinstance(p, str):
                _add("phone", p)

    # custom_fields: WhatsApp / Whatsapp / WA / вотсап / ватсап → channel_type='whatsapp'
    # Altegio возвращает custom_fields в одном из двух форматов:
    #   list[{title, value}]  — историческая форма
    #   dict{slug: value}     — текущая форма (например {"nomer-whatsapp": "+357..."})
    def _classify_cf(title_raw, raw_value):
        if isinstance(raw_value, dict):
            value = raw_value.get("value") or raw_value.get("data")
        else:
            value = raw_value
        if not value:
            return
        title = str(title_raw or "").lower()
        words = title.split()
        if "whatsapp" in title or "wa" in words or "вотсап" in title or "ватсап" in title:
            _add("whatsapp", value)
        elif "телефон" in title or "phone" in title:
            _add("phone", value)

    cf = d.get("custom_fields")
    if isinstance(cf, list):
        for f in cf:
            if not isinstance(f, dict):
                continue
            _classify_cf(f.get("title") or f.get("name"), f.get("value") or f.get("data"))
    elif isinstance(cf, dict):
        for key, raw_value in cf.items():
            # нормализация slug-ключа: "nomer-whatsapp" → "nomer whatsapp"
            title = str(key or "").replace("-", " ").replace("_", " ")
            _classify_cf(title, raw_value)

    return out


def _sync_extra_contacts(sb, cpk, data):
    """После UPSERT клиентов: достроить b_client_channel_link
    дополнительными контактами из payload (phone2 / custom_fields / phones).
    source='altegio_mirror'; защищены от перезаписи все строки, кроме altegio_mirror
    и пустых строк истории WhatsApp (bailey без клиента) — разбор ниже."""
    if not data:
        return

    altegio_ids = [safe_int(d.get("id")) for d in data]
    altegio_ids = [x for x in altegio_ids if x]
    if not altegio_ids:
        return

    # Map altegio_client_id → (client_id, primary_phone_uid)
    client_map: Dict[int, Tuple[int, str]] = {}
    for i in range(0, len(altegio_ids), 500):
        chunk = altegio_ids[i:i+500]
        try:
            r = (sb.client.table("b_client")
                 .select("client_id,altegio_client_id,phone_normalized")
                 .eq("company_id", cpk)
                 .in_("altegio_client_id", chunk)
                 .execute())
            for row in (r.data or []):
                aid = row.get("altegio_client_id")
                if aid is None:
                    continue
                client_map[aid] = (row["client_id"], row.get("phone_normalized") or "")
        except Exception as e:
            warn("client_channel_link", f"select b_client: {e}")
            return

    # Кандидаты на вставку
    candidates: List[Dict[str, Any]] = []
    for d in data:
        aid = safe_int(d.get("id"))
        if not aid or aid not in client_map:
            continue
        client_pk, phone_uid = client_map[aid]
        candidates.extend(_extract_extra_contacts(d, client_pk, cpk, phone_uid))

    if not candidates:
        STATS.add("client_channel_link", fetched=0, upserted=0)
        ok("client_channel_link", "b_client_channel_link: 0 (доп. контактов нет)")
        return

    # Защита существующих строк от перетаскивания на чужого клиента:
    # - altegio_mirror: пропускаем — UPSERT обновит запись в общем порядке.
    # - bailey + client_id IS NULL (пустая строчка из истории WhatsApp): можно
    #   перевязать на клиента из Altegio — primary такая строка не держит,
    #   конфликта индекса не возникает, LID-mapping (alt_uid) сохраняется.
    # - всё остальное (bailey с client_id, manual, orphan_link, preflight,
    #   import_lid): защищаем. Это ломает primary-индекс при дублях карточек
    #   Altegio (один физ. человек = две карточки → один WA-uid у двух
    #   client_id, перетягивание UPDATE'ом даёт две primary у принимающего и
    #   нарушает ux_b_client_channel_link_primary).
    uids = list({c["channel_uid"] for c in candidates})
    protected: set = set()
    relinkable_orphans: set = set()
    for i in range(0, len(uids), 500):
        chunk = uids[i:i+500]
        try:
            r = (sb.client.table("b_client_channel_link")
                 .select("channel_type,channel_uid,source,client_id")
                 .eq("company_id", cpk)
                 .in_("channel_uid", chunk)
                 .execute())
            for row in (r.data or []):
                src = row.get("source")
                cid = row.get("client_id")
                key = (row["channel_type"], row["channel_uid"])
                if src == "altegio_mirror":
                    continue  # обычный UPDATE
                if src == "bailey" and cid is None:
                    relinkable_orphans.add(key)
                    continue
                protected.add(key)
        except Exception as e:
            warn("client_channel_link", f"select existing: {e}")
            return

    # Финальная фильтрация и дедуп по (channel_type, channel_uid) на уровне батча
    seen_keys: set = set()
    rows: List[Dict[str, Any]] = []
    skipped_protected = 0
    relinked = 0
    for c in candidates:
        key = (c["channel_type"], c["channel_uid"])
        if key in protected:
            skipped_protected += 1
            continue
        if key in seen_keys:
            continue
        if key in relinkable_orphans:
            relinked += 1
        seen_keys.add(key)
        rows.append(c)

    n = sb.upsert_batch(
        "client_channel_link", "b_client_channel_link",
        rows, on_conflict="company_id,channel_type,channel_uid",
    )
    STATS.add("client_channel_link",
              fetched=len(candidates), upserted=n, skipped=skipped_protected)
    ok("client_channel_link",
       f"b_client_channel_link: {n}  защищено={skipped_protected}  "
       f"перевязано_из_истории={relinked}")


def _relink_orphaned_contacts(sb, cpk, data, complete):
    """Перенос осиротевшего контакта с мёртвой карточки на живую.

    Зачем. Altegio склеивает две карточки одного человека: одну удаляет, её номер
    переносит на оставшуюся. У нас связка канала остаётся висеть на удалённой карточке —
    _sync_extra_contacts защищает ручные и живые строки от переноса на другого клиента
    (без защиты рушится ux_b_client_channel_link_primary при дублях карточек Altegio).
    Цена: клиент теряет диалог (опознание входящего не находит живого владельца номера,
    сообщения уезжают в «ничьи») и перестаёт получать отправки (у живой карточки нет
    кандидатов на канал). Живой случай — клиентка 25936 → 25166 на боевой, 2026-08-29,
    серия qa001_repair; до этого прохода лечилось только разовым скриптом.

    Условие переноса узкое, обе половины обязательны:
      1) нынешний владелец связки помечен удалённым (b_client.is_deleted = true);
      2) этот же номер называет РОВНО ОДНА живая карточка в свежей выгрузке Altegio.
    Претендентов больше одного — не трогаем и говорим об этом строкой: выбирать между
    двумя живыми значит гадать, чья это переписка. Претендентов ноль — обычное дело
    (номер никто не перенимал), молчим.

    ДВА ГАРДА, оба обязательны, и оба той же природы, что три гарда reconcile_vanished:
      - режим full. В fast клиенты идут инкрементально (changed_after), и «ровно один
        претендент» считался бы по КУСКУ выгрузки: второй живой претендент на тот же
        номер просто не приехал бы, и связка уехала бы к первому попавшемуся молча.
        Быстрый прогон идёт пять раз в сутки — без гарда защита ослабевала бы
        в пяти прогонах из шести;
      - complete=True. Оборванная полная выгрузка неполна ровно так же.

    Идёт ПОСЛЕ reconcile_vanished: пометку «удалён» ставит она, и до неё условие 1
    не выполнено ни для кого — перенос случился бы только следующей ночью.

    Чего проход НЕ делает: не переносит переписку (b_comm_event), не назначает связку
    основной для канала (приезжает с is_primary_for_channel=false — иначе два основных
    контакта у принимающего роняют уникальный указатель) и не трогает связки, чей
    владелец жив. Переписка, накопившаяся на мёртвой карточке до переноса, остаётся
    там: двигать её задним числом автоматикой опаснее, чем перенести контакт.
    """
    ph = "client_channel_link"
    if SYNC_MODE != "full":
        info(ph, "перевязка: пропущена — режим не full (в fast список клиентов неполон)")
        return
    if not complete:
        info(ph, "перевязка: пропущена — выгрузка неполная (complete=False)")
        return
    if not data:
        return

    # 1. Кто на что претендует по свежей выгрузке: номер → множество наших живых клиентов.
    altegio_ids = [x for x in (safe_int(d.get("id")) for d in data) if x]
    if not altegio_ids:
        return

    client_map: Dict[int, Tuple[int, str, bool]] = {}
    for i in range(0, len(altegio_ids), 500):
        chunk = altegio_ids[i:i+500]
        try:
            r = (sb.client.table("b_client")
                 .select("client_id,altegio_client_id,phone_normalized,is_deleted")
                 .eq("company_id", cpk)
                 .in_("altegio_client_id", chunk)
                 .execute())
            for row in (r.data or []):
                aid = row.get("altegio_client_id")
                if aid is None:
                    continue
                client_map[aid] = (row["client_id"],
                                   row.get("phone_normalized") or "",
                                   bool(row.get("is_deleted")))
        except Exception as e:
            warn(ph, f"перевязка: select b_client: {e}")
            return

    claims: Dict[Tuple[str, str], set] = {}
    for d in data:
        aid = safe_int(d.get("id"))
        if not aid or aid not in client_map:
            continue
        client_pk, phone_uid, deleted = client_map[aid]
        # Мёртвая карточка претендентом не бывает. На деле сюда попасть нельзя: upsert
        # клиентов прошёл строкой выше и снял пометку у всех, кто приехал в выгрузке.
        # Проверка оставлена нарочно — она держит правило на месте, если порядок фаз
        # когда-нибудь изменится.
        if deleted:
            continue
        if phone_uid:
            claims.setdefault(("phone", phone_uid), set()).add(client_pk)
            claims.setdefault(("whatsapp", phone_uid), set()).add(client_pk)
        for c in _extract_extra_contacts(d, client_pk, cpk, phone_uid):
            claims.setdefault((c["channel_type"], c["channel_uid"]), set()).add(client_pk)

    if not claims:
        return

    # 2. Кто этими номерами владеет сейчас.
    # Пагинация .range() со стабильным порядком — по образцу select_active_ref_ids.
    # Один номер живёт двумя строками сразу (phone и whatsapp), поэтому чанк из uid
    # даёт больше строк, чем uid, и без страниц ответ молча обрезался бы: часть
    # осиротевших связок осталась бы невылеченной без единого признака.
    uids = list({uid for (_, uid) in claims})
    existing: List[Dict[str, Any]] = []
    PAGE = 1000
    for i in range(0, len(uids), 500):
        chunk = uids[i:i+500]
        offset = 0
        while True:
            try:
                r = (sb.client.table("b_client_channel_link")
                     .select("link_id,client_id,channel_type,channel_uid,source,is_primary_for_channel")
                     .eq("company_id", cpk)
                     .in_("channel_uid", chunk)
                     .order("link_id")
                     .range(offset, offset + PAGE - 1)
                     .execute())
            except Exception as e:
                warn(ph, f"перевязка: select b_client_channel_link: {e}")
                return
            page = r.data or []
            existing.extend(page)
            if len(page) < PAGE:
                break
            offset += PAGE

    owner_ids = {row["client_id"] for row in existing if row.get("client_id")}
    dead_owners: set = set()
    owner_list = list(owner_ids)
    for i in range(0, len(owner_list), 500):
        chunk = owner_list[i:i+500]
        try:
            r = (sb.client.table("b_client")
                 .select("client_id,is_deleted")
                 .eq("company_id", cpk)
                 .in_("client_id", chunk)
                 .execute())
            for row in (r.data or []):
                if row.get("is_deleted"):
                    dead_owners.add(row["client_id"])
        except Exception as e:
            warn(ph, f"перевязка: select владельцев связок: {e}")
            return

    # 3. Отбор и перенос.
    moved, ambiguous, dry = 0, 0, 0
    for row in existing:
        owner = row.get("client_id")
        if owner is None or owner not in dead_owners:
            continue
        pretenders = claims.get((row["channel_type"], row["channel_uid"]), set()) - {owner}
        if not pretenders:
            continue
        if len(pretenders) > 1:
            ambiguous += 1
            # note, а не warn: отказ по неоднозначности — спроектированное поведение,
            # а не сбой прогона. warn поднимает счётчик замечаний и держал бы у салона
            # «загрузка с оговорками» каждую ночь, пока человек не разведёт две карточки
            # руками, — а сам проход это состояние снять не может.
            note(ph, f"перевязка пропущена: связка {row['link_id']} "
                     f"({row['channel_type']} {row['channel_uid']}) — живых претендентов "
                     f"{len(pretenders)}: {sorted(pretenders)}")
            continue
        new_owner = next(iter(pretenders))
        if DRY_RUN:
            dry += 1
            dry_log(ph, f"SKIP UPDATE b_client_channel_link link_id={row['link_id']} "
                        f"client_id {owner}→{new_owner} ({row['channel_type']} {row['channel_uid']})")
            continue
        try:
            (sb.client.table("b_client_channel_link")
             .update({"client_id": new_owner, "is_primary_for_channel": False})
             .eq("company_id", cpk)
             .eq("link_id", row["link_id"])
             .execute())
            moved += 1
            # note, а не info: смена владельца номера — единственное место фазы, которое
            # переписывает принадлежность переписки, и разбирать её потом придётся по следу.
            # info живёт только в консоли прогона, note доезжает в b_sync_log.error_details.
            note(ph, f"перевязано: связка {row['link_id']} {row['channel_type']} "
                     f"{row['channel_uid']} — с мёртвой карточки {owner} на живую {new_owner} "
                     f"(источник {row.get('source') or '—'})")
        except Exception as e:
            warn(ph, f"перевязка связки {row['link_id']}: {e}")

    # Статистика кладётся всегда, в том числе нулевая: у соседних фаз так же, и молчание
    # прохода в ИТОГАХ было бы неотличимо от того, что его не звали вовсе.
    STATS.add("client_channel_link_relink", fetched=len(existing),
              upserted=moved + dry, skipped=ambiguous)
    ok(ph, f"перевязка осиротевших контактов: перенесено {moved}, "
           f"пропущено по неоднозначности {ambiguous}"
           + (f", в сухом прогоне намечено {dry}" if dry else ""))


def phase5_clients(api, sb, cpk):
    """Клиенты через GET /clients/{api.cid}.
    mode=fast: с changed_after (ISO datetime) — только изменённые.
    mode=full: без changed_after — полная выгрузка всех клиентов.
    POST /clients/search НЕ поддерживает changed_after — не используем."""
    log_phase(5,"Клиенты → b_client  [GET /clients/{id}]")

    params = {}
    if SYNC_MODE == "fast" and _LAST_SYNC_AT:
        params["changed_after"] = _LAST_SYNC_AT[:19]
        info("clients", f"mode=fast: changed_after={params['changed_after']}")
    else:
        info("clients", f"mode={SYNC_MODE}: полная выгрузка всех клиентов")

    data, complete = api.fetch_complete_list(ENTITY_FETCH["clients"], extra_params=params)

    info("clients", f"Получено: {len(data)} (complete={complete})")
    rows, skip_no_id, seen_ids = [], 0, set()
    for d in data:
        row = _parse_client_row(d, cpk)
        if row is None: skip_no_id += 1; continue
        seen_ids.add(row["altegio_client_id"])
        rows.append(row)
    n = sb.upsert_batch("clients","b_client",rows,on_conflict="altegio_client_id,company_id")
    STATS.add("clients",fetched=len(data),upserted=n,skipped=skip_no_id)
    ok("clients",f"b_client: {n}  пропущено={skip_no_id}")
    _sync_extra_contacts(sb, cpk, data)
    # Закрытие parked-бага: исчезнувший клиент раньше НЕ помечался (_parse_client_row
    # читает is_deleted из payload, которого Altegio не шлёт → флаг не ставился).
    # Сверка-по-отсутствию ставит его. ВНИМАНИЕ: гард SYNC_MODE!=full в reconcile
    # критичен — в fast клиенты идут инкрементально (changed_after), seen неполон.
    reconcile_vanished(sb, cpk, ENTITY_FETCH["clients"], seen_ids, complete)
    # Только ПОСЛЕ сверки-по-отсутствию: она ставит пометку «удалён», на которой стоит
    # первая половина условия переноса. До неё условие не выполнено ни для кого.
    _relink_orphaned_contacts(sb, cpk, data, complete)
    return data

# =============================================================================
# PHASE 6: VISITS
# b_visit_service / b_visit_goods — нет UNIQUE constraint в новой схеме.
# Стратегия: DELETE WHERE record_id IN (batch_ids) → INSERT fresh rows.
# =============================================================================

def _visit_row(d, cpk, salon_tz=None, tz_misses=None):
    rid   = safe_int(d.get("id"))
    vdate = parse_date(d.get("datetime") or d.get("date"))
    if not rid or not vdate: return None
    # Время записи — часы салона с поясом на день ответа Altegio, а не на день визита:
    # запись на зимнюю дату, отданная летом, несёт летний пояс, и parse_dt сдвигал её
    # на час (живая проверка обеих баз 2026-10-06). Пояс строки отбрасывается, цифры
    # читаются в поясе салона — как у платежей визита (ARCH-048 FR-19) и как пишет
    # то же поле приложение (parseNaiveInTz). Пояс салона не прочитан либо строка
    # не разобралась — прежний способ, и это видно замечанием в журнале прогона.
    raw_dt = d.get("datetime") or d.get("date")
    visit_dt = parse_dt_salon_local(raw_dt, salon_tz)
    if visit_dt is None:
        raw_dt_s = str(raw_dt or "").strip()
        if tz_misses is not None and len(raw_dt_s) >= 16 and not raw_dt_s.isdigit():
            tz_misses.append(rid)
        visit_dt = parse_dt(raw_dt)
    client_obj = d.get("client") or {}; staff_obj = d.get("staff") or {}
    services   = d.get("services") or []; goods = d.get("goods_transactions") or []
    svc_sum  = sum(safe_float(s.get("first_cost") or s.get("cost") or s.get("amount",0)) for s in services)
    svc_paid = sum(safe_float(s.get("cost_to_pay") or s.get("manual_cost") or s.get("cost",0)) for s in services)
    svc_disc = sum(safe_float(s.get("discount",0)) for s in services)
    g_sum    = sum(safe_float(g.get("cost") or g.get("amount",0)) for g in goods)
    g_disc   = sum(safe_float(g.get("discount",0)) for g in goods)
    return {
        "altegio_record_id": rid, "company_id": cpk,
        "altegio_client_id": safe_int(client_obj.get("id") if isinstance(client_obj,dict) else d.get("client_id")),
        "altegio_staff_id":  safe_int(staff_obj.get("id")  if isinstance(staff_obj,dict)  else d.get("staff_id")),
        "visit_date":        vdate, "visit_datetime": visit_dt,
        "duration_seconds":  safe_int(d.get("seance_length")),
        "services_sum":      round(svc_sum,2), "services_paid":     round(svc_paid,2),
        "services_discount": round(svc_disc,2),"goods_sum":         round(g_sum,2),
        "goods_discount":    round(g_disc,2),
        "total_sum":         round(svc_paid+g_sum,2), "services_count": len(services),
        "attendance":  safe_int(d.get("visit_attendance") if d.get("visit_attendance") is not None else d.get("attendance"),0),
        "is_online":   bool(d.get("online",False)), "is_deleted": bool(d.get("deleted",False)),
        "visit_comment": safe_str(d.get("comment"),1000),
        # Личная ссылка клиента на запись — её подставляет переменная {record_link} в тексты
        # сообщений. До 2026-11-25 её раскладывали только уведомление Altegio и обратная запись,
        # а выгрузка нет: у салона, подключённого после 2026-04-08, все визиты из выгрузки
        # оставались без ссылки, и SMS-напоминание уходило со скобками (боевая, один из салонов;
        # долг 7AH). Значение Altegio пишется как есть: замер боевой 2026-11-25 — за 30 дней
        # 1986 записей, пустой ссылки в сырье нет ни у одной, расхождения с колонкой нет.
        "short_link": safe_str(d.get("short_link"), 500),
        # is_first_visit / is_return_visit здесь НЕ передаются (ARCH-048 FR-46, слово
        # владельца 2026-09-17): у признаков один писатель — ночной расчёт
        # (etl/b_calc_metrics.py, фаза 8), он ставит их в обе стороны. Прежде строка
        # несла False у каждого затронутого визита, и после дневной выгрузки признаки
        # были ложны до ночи. Новая строка визита получает умолчание таблицы (false).
        "raw_data": d,
        # create_date — настоящий момент, пояс строки у него верен (замер 2026-10-06):
        # читается parse_dt, по часам салона его читать нельзя.
        "altegio_created_at": parse_dt(d.get("create_date") or d.get("created_at")),
    }

def _svc_rows(d, cpk):
    rid=safe_int(d.get("id")); vdate=parse_date(d.get("datetime") or d.get("date"))
    if not rid or not vdate: return []
    return [{"altegio_record_id":rid,"company_id":cpk,"visit_date":vdate,
             "altegio_service_id":safe_int(s.get("id") or s.get("service_id")),
             "service_title":catalog_str(s.get("title"),255),
             "amount":safe_float(s.get("cost_to_pay") or s.get("manual_cost") or s.get("cost",0)),
             "discount":safe_float(s.get("discount",0)),"cost_price":safe_float(s.get("cost_per_unit",0)),
             "quantity":safe_int(s.get("amount"),1)} for s in (d.get("services") or [])]

def _good_rows(d, cpk):
    rid=safe_int(d.get("id")); vdate=parse_date(d.get("datetime") or d.get("date"))
    if not rid or not vdate: return []
    return [{"altegio_record_id":rid,"company_id":cpk,"visit_date":vdate,
             "altegio_good_id":safe_int(g.get("good_id") or g.get("id")),
             "good_title":safe_str(g.get("title") or g.get("good_title"),255),
             "amount":safe_float(g.get("cost") or g.get("amount",0)),
             "discount":safe_float(g.get("discount",0)),
             "quantity":safe_int(g.get("amount") or g.get("quantity"),1),
             "cost_price":safe_float(g.get("cost_per_unit",0))} for g in (d.get("goods_transactions") or [])]

def _replace_visit_lines(ph, sb, cpk, table, ids, rows):
    """Состав визита «стереть — записать» (серия data_altegio, блок 1, карточка 23J).
    ids — записи прохода, чей состав переписывается (те, у кого список пришёл, — и у состава,
    и у держаний мест); rows — строки этих записей. Стирается
    состав всех ids; вставляются строки только тех, чьё стирание прошло: сорванное
    стирание — предупреждение, вставки по этим записям нет (лучше прежний или пустой
    состав, чем двойники). Сорвалась вставка после стирания — состав записей пачки
    стирается заново и пачка вставляется ещё раз; не прошло — ошибка прохода с числом
    записей, чей состав пуст или неполон: при
    дополняющем проходе такая запись получит состав, только когда изменится в Altegio.
    Возвращает число вставленных строк."""
    ids = list(dict.fromkeys(i for i in ids if i))
    if not ids:
        return 0
    removed, failed = sb.delete_by_ids(ph, table, cpk, "altegio_record_id", ids, with_status=True)
    keep = set(ids) - set(failed)
    put = [r for r in rows if r.get("altegio_record_id") in keep]
    if failed:
        warn(ph, f"{table}: стирание сорвалось у {len(failed)} записей — вставка по ним "
                 f"пропущена, состав прежний (или пуст, если стирание дошло до базы "
                 f"без ответа) (company={cpk})")
    # Пачки режутся по записям: состав одной записи не делится между пачками. Повтор
    # сорванной пачки — «стереть состав её записей — вставить»: первая попытка могла дойти
    # до базы без ответа, и простой повтор удвоил бы состав (у таблиц нет ключа).
    by_rec: Dict[Any, list] = {}
    for r in put:
        by_rec.setdefault(r.get("altegio_record_id"), []).append(r)
    batches, cur_b = [], []
    for rid_rows in by_rec.values():
        if cur_b and len(cur_b) + len(rid_rows) > SB_BATCH:
            batches.append(cur_b); cur_b = []
        cur_b.extend(rid_rows)
    if cur_b:
        batches.append(cur_b)
    n, lost = 0, set()
    for batch in batches:
        got, ok_ = sb.insert_batch(ph, table, batch, with_status=True)
        if not ok_:
            rids = list(dict.fromkeys(r.get("altegio_record_id") for r in batch))
            _, refail = sb.delete_by_ids(ph, table, cpk, "altegio_record_id", rids, with_status=True)
            if not refail:
                got, ok_ = sb.insert_batch(ph, table, batch, with_status=True)
        if ok_:
            n += got
        else:
            lost |= {r.get("altegio_record_id") for r in batch}
    if lost:
        err(ph, f"{table}: вставка не прошла и с повтором — у {len(lost)} записей состав "
                f"пуст или неполон до следующей правки записи в Altegio (company={cpk})")
    # Счёт снятых строк — по образцу b_staff_schedule_dropped: fetched — записей
    # с пришедшим списком, upserted — снятых строк.
    STATS.add(f"{table}_removed", fetched=len(ids), upserted=removed)
    info(ph, f"{table}: переписан состав {len(keep)} записей — снято строк {removed}, "
             f"вставлено {n} (company={cpk})")
    return n

def _upsert_visits_batch(ph, api_data, cpk, sb):
    visit_rows, svc_rows, good_rows = [], [], []; parse_errs = 0
    # Пояс салона для времени записи — тем же чтением карточки компании, что у платежей (phase9).
    company_row = sb.select_one("b_company", "company_id", cpk)
    salon_tz = _validate_timezone((company_row or {}).get("timezone"))
    tz_misses = []
    for d in api_data:
        vr = _visit_row(d, cpk, salon_tz, tz_misses)
        if vr is None: parse_errs+=1; continue
        visit_rows.append(vr); svc_rows.extend(_svc_rows(d,cpk)); good_rows.extend(_good_rows(d,cpk))
    info(ph,f"visits={len(visit_rows)}  svc={len(svc_rows)}  goods={len(good_rows)}  parse_err={parse_errs}")
    if tz_misses:
        warn(ph,
             f"время записи: пояс салона не прочитан "
             f"(b_company.timezone={((company_row or {}).get('timezone'))!r}) либо строка "
             f"не разобралась — {len(tz_misses)} записей записаны с поясом строки Altegio, "
             f"как до починки (company={cpk})")

    # b_visit — upsert (есть UNIQUE constraint)
    n_v = sb.upsert_batch(ph,"b_visit",visit_rows,on_conflict="altegio_record_id,company_id")

    # b_visit_service / b_visit_goods — нет UNIQUE → DELETE + INSERT
    record_ids = [r["altegio_record_id"] for r in visit_rows]
    # Серия data_altegio, блок 1 (карточка 23J, ответ владельца 41): состав стирается по
    # ВСЕМ записям прохода, у которых список пришёл (ключ в ответе — список, пустой тоже),
    # а не только когда хоть у одной записи прохода строки есть: запись, у которой в Altegio
    # убрали все услуги или товары, теряет их и у нас. Записи без списка в ответе не
    # трогаются. Сорвалось стирание — строки этих записей не вставляются (иначе состав
    # задвоится); перепишет проход, который снова возьмёт запись.
    live_ids = set(record_ids)
    svc_ids  = [safe_int(d.get("id")) for d in api_data
                if safe_int(d.get("id")) in live_ids and isinstance(d.get("services"), list)]
    good_ids = [safe_int(d.get("id")) for d in api_data
                if safe_int(d.get("id")) in live_ids and isinstance(d.get("goods_transactions"), list)]
    n_s = _replace_visit_lines(ph, sb, cpk, "b_visit_service", svc_ids, svc_rows)
    n_g = _replace_visit_lines(ph, sb, cpk, "b_visit_goods", good_ids, good_rows)

    # --- b_visit_resource ← raw_data.resource_instance_ids (ARCH-028, TASK-004) ---
    # Держания переписываются только у записей, где Altegio прислал список (пустой тоже) и строка
    # визита разобралась (ARCH-107 FR-22; то же правило — mirrorVisitResources продукта): нет
    # списка — нет сведений, держание не трогается. Повтор номера места вставляется один раз
    # (ключ b_visit_resource_uq).
    vr_rows, vr_ids, vr_seen = [], [], set()
    for d in api_data:
        rid = safe_int(d.get("id"))
        if rid not in live_ids: continue
        raw = d.get("resource_instance_ids")
        if not isinstance(raw, list): continue
        vr_ids.append(rid)
        for iid_raw in raw:
            iid = safe_int(iid_raw)
            if not iid or (rid, iid) in vr_seen: continue
            vr_seen.add((rid, iid))
            vr_rows.append({
                "altegio_record_id":   rid,
                "altegio_instance_id": iid,
                "company_id":          cpk,
                "synced_at":           now_iso(),
            })
    # «Стереть — записать» тем же помощником, что состав визита (серия data_altegio, блок 8,
    # карточка 2N7): сорвалось стирание — ресурсы этих записей не вставляются. Прежде вставка
    # шла всё равно и на живой базе падала целой пачкой на уникальном ключе
    # b_visit_resource_uq (патч 449): соседи, чьё стирание прошло, теряли держания, а у записи
    # со сменённым ресурсом старое держание оставалось рядом с новым.
    n_vr = _replace_visit_lines(ph, sb, cpk, "b_visit_resource", vr_ids, vr_rows)

    return n_v, n_s, n_g, n_vr, parse_errs

def phase6_visits(api, sb, cpk):
    log_phase(6,f"Визиты → b_visit / b_visit_service / b_visit_goods  [{DATE_FROM}…{DATE_TO}]")
    data = api.fetch_records_chunked("visits",f"/records/{api.cid}",DATE_FROM,DATE_TO)
    info("visits",f"Получено уникальных записей: {len(data)}")
    if not data: note("visits","Визиты не получены"); return
    if INCREMENTAL and _LAST_SYNC_AT:
        before = len(data); data = [d for d in data if not should_skip(d.get("last_change_date"))]
        info("visits",f"Incremental: пропущено {before-len(data)} неизменённых")
    n_v, n_s, n_g, n_vr, pe = _upsert_visits_batch("visits",data,cpk,sb)
    STATS.add("visits",        fetched=len(data),upserted=n_v,skipped=pe)
    STATS.add("visit_services",fetched=len(data),upserted=n_s)
    STATS.add("visit_goods",   fetched=len(data),upserted=n_g)
    STATS.add("visit_resource",fetched=len(data),upserted=n_vr)
    ok("visits",f"b_visit={n_v}  svc={n_s}  goods={n_g}  res={n_vr}")

def phase6b_upcoming(api, sb, cpk):
    # Окно — с сегодняшнего дня (ARCH-056 FR-1): удаление записи на сегодня видно только здесь,
    # фаза прошлого окна удалённых не запрашивает. «Сегодня» — дата машины, как у всех фаз (FR-4).
    today = datetime.date.today()
    date_from = today.strftime("%Y-%m-%d")
    date_to   = (today+datetime.timedelta(days=DAYS_AHEAD)).strftime("%Y-%m-%d")
    log_phase("6b",f"Будущие записи → b_visit  [{date_from}…{date_to}]")
    data = api.fetch_records_chunked("upcoming",f"/records/{api.cid}",date_from,date_to,
                                     extra_params={"with_deleted": 1})
    if not data: note("upcoming","Нет будущих записей"); return
    # Удалённая запись проходит при любой отметке (FR-2): Altegio отдаёт её и с «пришёл»,
    # и с «не пришёл», на сегодня и вперёд, с полным набором полей (проба 2026-10-07).
    # Живая запись сегодняшнего дня здесь не пишется (FR-3): её пишет фаза прошлого окна
    # со своим пропуском неизменённых, иначе каждый проход переписывал бы её ответом,
    # прочитанным минуту назад. Живые с завтрашнего дня — прежний отбор по отметке.
    def _keep(d):
        if bool(d.get("deleted",False)): return True
        rec_date = parse_date(d.get("datetime") or d.get("date"))
        if rec_date and rec_date <= date_from: return False
        return safe_int(d.get("visit_attendance") or d.get("attendance"),0) in (0,2)
    fetched = len(data)
    data = [d for d in data if _keep(d)]
    n_del = sum(1 for d in data if bool(d.get("deleted",False)))
    info("upcoming",f"получено {fetched}, к записи {len(data)}, из них удалённых {n_del}")
    n_v, n_s, _, n_vr, pe = _upsert_visits_batch("upcoming",data,cpk,sb)
    STATS.add("upcoming",         fetched=len(data),upserted=n_v,skipped=pe)
    STATS.add("upcoming_services",fetched=len(data),upserted=n_s)
    STATS.add("upcoming_resource",fetched=len(data),upserted=n_vr)
    ok("upcoming",f"b_visit={n_v}  svc={n_s}  res={n_vr}")

def _deleted_past_walk(api, ph, path, d_from, d_to):
    """Обход окна прохода удалённых записей прошедших дней — тем же рисунком, что
    Altegio.fetch_records_chunked: резка окна по месяцам, страницы общего размера,
    ключ with_deleted в каждом запросе.

    Свой обход, а не общий, потому что проходу нужно то, чего общий не сообщает никак:
    оборвался ли он и на каком куске (ARCH-056 FR-23), и сколько запросов сделано
    (NFR-4). Общий обход при этом не тронут — прежние фазы записей получают и печатают
    то же, что раньше.

    Возвращает (записи без повторов, число запросов, обрывы). Обрыв — строка с границами
    месяца и страницей: Altegio отказал либо листание месяца упёрлось в MAX_PAGES.
    Остаток оборванного месяца не запрашивается, следующие месяцы обходятся."""
    rows, seen_ids, requests, breaks = [], set(), 0, []
    one_day = datetime.timedelta(days=1)
    cur = d_from
    while cur <= d_to:
        month_end = min(
            datetime.date(cur.year + (cur.month // 12), (cur.month % 12) + 1, 1) - one_day,
            d_to
        )
        page = 1
        while page <= MAX_PAGES:
            params = {"start_date": cur.strftime("%Y-%m-%d"),
                      "end_date":   month_end.strftime("%Y-%m-%d"),
                      "page": page, "count": PAGE_SIZE, "with_deleted": 1}
            code, body, ms = api.get(path, params)
            requests += 1
            data = safe_data(body)
            api_log(ph, path, code, len(data), ms, f"{cur}–{month_end} page={page}")
            if code != 200 or not (isinstance(body, dict) and body.get("success")):
                breaks.append(f"{cur}…{month_end}, страница {page} — Altegio отказал "
                              f"(HTTP {code})")
                break
            if not data: break
            for rec in data:
                rid = safe_int(rec.get("id"))
                if rid and rid not in seen_ids:
                    seen_ids.add(rid); rows.append(rec)
            _progress_tick(0)
            if len(data) < PAGE_SIZE: break
            page += 1
        else:
            breaks.append(f"{cur}…{month_end}, после страницы {MAX_PAGES} — "
                          f"листание упёрлось в предел страниц")
        cur = month_end + one_day
    return rows, requests, breaks

def phase6c_deleted_past(api, sb, cpk):
    """Ночной проход удалённых записей прошедших дней (ARCH-056 FR-18 — FR-23).

    Спрашивает записи окна [сегодня − DELETED_PAST_DAYS … вчера] вместе с удалёнными
    и гасит у нас те, что Altegio отдал с явным признаком удаления. Сегодняшний день
    в окно не входит — его удалённые записи берёт фаза будущих записей (FR-1);
    «сегодня» — дата машины, как у всех фаз (FR-4).

    Чего проход не делает намеренно. Живые записи ответа не пишет, не сравнивает и не
    трогает (FR-19). У удалённой записи ставит одну пометку и ничего больше:
    _upsert_visits_batch здесь не зовётся, потому что у удалённой записи Altegio меняет
    часть полей, а прошедший визит несёт данные, по которым уже посчитаны цифры (FR-20).
    Удалённую запись, которой у нас нет, не заводит. Пометку не снимает.

    Зовётся только полным режимом и не в первичной загрузке салона (FR-18)."""
    ph = "deleted_past"
    today  = datetime.date.today()
    d_from = today - datetime.timedelta(days=DELETED_PAST_DAYS)
    d_to   = today - datetime.timedelta(days=1)
    log_phase("6c", f"Удалённые записи прошедших дней → b_visit.is_deleted  [{d_from}…{d_to}]")
    if ORDER_KIND == "initial":
        info(ph, "пропущен — первичная загрузка салона: гасить у нового салона нечего, "
                 "а запросы легли бы под её предел времени (ARCH-056 FR-18)")
        return
    rows, requests, breaks = _deleted_past_walk(api, ph, f"/records/{api.cid}", d_from, d_to)
    # Явный признак удаления — логическое true в ответе, и только оно (FR-19).
    deleted_ids = {safe_int(d.get("id")) for d in rows if d.get("deleted") is True}
    deleted_ids.discard(None)
    info(ph, f"обход: запросов {requests}, записей в ответе {len(rows)}, "
             f"из них удалённых {len(deleted_ids)}")
    # Оборванный обход — замечание, а не уведомление: ночь без гашения по куску окна
    # не должна пройти молча (FR-23). Полученное до обрыва гасится ниже как обычно:
    # каждая запись гасится по своему признаку, неполный ответ лишнего не гасит.
    if breaks:
        warn(ph, f"обход оборван, удалённые записи недополучены — добор следующей ночью "
                 f"(company={cpk}): " + "; ".join(breaks))
    if not deleted_ids:
        STATS.add("visit_deleted_past", fetched=0, upserted=0)
        ok(ph, "гасить нечего — удалённых записей в ответе нет")
        return
    live, unread = sb.select_live_visit_days(ph, cpk, deleted_ids)
    # Не прочитанное — не «гасить нечего»: строка называет несверенное прямо, чтобы сбой
    # чтения не читался в журнале как чистая ночь. Замечание о самом сбое уже дал метод.
    if unread:
        info(ph, f"не сверено {unread} из {len(deleted_ids)} удалённых записей ответа — "
                 f"чтение наших строк не удалось (замечание выше); добор следующей ночью")
    if not live:
        STATS.add("visit_deleted_past", fetched=len(deleted_ids), upserted=0, skipped=unread)
        if not unread:
            ok(ph, f"гасить нечего — из {len(deleted_ids)} удалённых записей ответа у нас "
                   f"каждая либо уже помечена, либо не заведена")
        return
    marked = sb.soft_delete_visits(ph, cpk, set(live))
    if DRY_RUN:
        STATS.add("visit_deleted_past", fetched=len(deleted_ids), upserted=len(live),
                  skipped=unread)
        note(ph,
             f"погашено {len(live)} записей прошедших дней, удалённых в Altegio "
             f"(окно {d_from}…{d_to}, company={cpk}, DRY_RUN — без записи): "
             f"{_tx_brief(live, days=live)}")
        return
    # Счёт и слово «погашено» — по числу действительно обновлённых строк, а не подлежавших:
    # при сбое пометки куска (ошибка — строкой выше, её дал метод) они расходятся.
    STATS.add("visit_deleted_past", fetched=len(deleted_ids), upserted=marked, skipped=unread)
    if marked == len(live):
        note(ph,
             f"погашено {marked} записей прошедших дней, удалённых в Altegio "
             f"(окно {d_from}…{d_to}, company={cpk}, обновлено {marked}): "
             f"{_tx_brief(live, days=live)}")
    else:
        note(ph,
             f"погашено {marked} записей прошедших дней, удалённых в Altegio, — пометка "
             f"неполная: подлежало {len(live)}, обновлено {marked} "
             f"(окно {d_from}…{d_to}, company={cpk}); подлежавшие: "
             f"{_tx_brief(live, days=live)}")

def phase7a_product_categories(api, sb, cpk):
    """Категории товаров -> b_product_category.
    GET /company/{api.cid}/goods_categories/0 — корневые категории.
    Рекурсивно обходим дерево через children.
    """
    log_phase("7a","Категории товаров → b_product_category")
    root_cats, complete = api.fetch_complete_list(ENTITY_FETCH["product_categories"])
    info("product_categories", f"Получено корневых: {len(root_cats)} (complete={complete})")
    if not root_cats:
        info("product_categories","Категорий товаров нет")
        return
    all_cats = []
    def collect_categories(cats, parent_id=None):
        for c in cats:
            cid_val = safe_int(c.get("id") or c.get("category_id"))
            if not cid_val: continue
            all_cats.append({
                "altegio_category_id": cid_val,
                "company_id": cpk,
                "parent_category_id": parent_id,
                "title": safe_str(c.get("title"), 255),
                "is_chain": bool(c.get("is_chain", False)),
            })
            children = c.get("children")
            if children:
                collect_categories([ch for ch in children if ch.get("is_category")], parent_id=cid_val)
    collect_categories(root_cats, parent_id=None)
    if not all_cats:
        info("product_categories","Категорий товаров не распознано")
        return
    n = sb.upsert_batch("product_categories","b_product_category",all_cats,on_conflict="altegio_category_id,company_id")
    STATS.add("product_categories",fetched=len(root_cats),upserted=n)
    ok("product_categories",f"b_product_category: {n}")
    # ОСОЗНАННО БЕЗ reconcile_vanished (Block 4): complete считается по КОРНЕВЫМ
    # категориям (meta.count корня), а в таблицу пишется всё дерево (корни+children).
    # Полнота вложенных ветвей плоским count не доказана — обрезанная ветвь children
    # внутри полного набора корней дала бы ложный complete → ложное удаление дочерних.
    # Включить сверку, только подтвердив атомарность GET goods_categories/0 (см. конфиг
    # ENTITY_FETCH product_categories + medium-находка code-review B2).

def phase7_products(api, sb, cpk):
    log_phase(7,"Товары → b_product")
    data, complete = api.fetch_complete_list(ENTITY_FETCH["products"])
    info("products", f"Получено: {len(data)} (complete={complete}) — постраничный обход, чинит обрезку")
    rows, skipped, seen_ids = [], 0, set()
    cat_map = _category_map("products", sb, "b_product_category", cpk)
    for d in data:
        gid = safe_int(d.get("good_id") or d.get("id"))
        if not gid: skipped+=1; continue
        seen_ids.add(gid)
        altegio_cat_id = safe_int(d.get("category_id"))
        row = {"altegio_good_id":gid,"company_id":cpk,
               "title":safe_str(d.get("title"),255),
               "unit":safe_str(d.get("unit_short_title") or d.get("unit"),50),
               # Закупочная цена товара (salons20_fixes 3.1, 96T): только actual_cost —
               # допущение по имени поля, на данных дома не сверено (сверка — строка
               # «сделано» блока 3.1). Пусто — NULL (маржа — прочерк), а не ноль.
               "cost_price":safe_float(d.get("actual_cost"), None),
               "is_active":True,
               # webhook_kinds блок 2.3а (ответ владельца 11): товар, пришедший
               # в ответе Altegio, жив — вернувшийся снимает пометку «удалён» сам,
               # как мастер и услуга (фазы 2 и 4). Сверка-по-отсутствию ниже ставит
               # true уже ПОСЛЕ записи — порядок «записать → сверка» прежний.
               "is_deleted":False,
               "raw_data":d}
        # Карта не прочиталась — раздел не пишется ни у одного товара (_category_map).
        if cat_map is not None:
            row["category_id"] = cat_map.get(altegio_cat_id) if altegio_cat_id else None
        rows.append(row)
    n = sb.upsert_batch("products","b_product",rows,on_conflict="altegio_good_id,company_id")
    STATS.add("products",fetched=len(data),upserted=n,skipped=skipped)
    ok("products",f"b_product: {n}")
    reconcile_vanished(sb, cpk, ENTITY_FETCH["products"], seen_ids, complete)

    # --- Обновить title в b_product_category из поля "category" товаров ---
    # goods_categories API возвращает системные "Category {ID}",
    # а реальные названия приходят в goods API в поле "category"
    cat_titles = {}
    for d in data:
        altegio_cat_id = safe_int(d.get("category_id"))
        cat_name = safe_str(d.get("category"), 255)
        if altegio_cat_id and cat_name:
            cat_titles[altegio_cat_id] = cat_name
    if cat_titles:
        updated = 0
        for altegio_cat_id, real_title in cat_titles.items():
            try:
                sb.client.from_("b_product_category") \
                    .update({"title": real_title}) \
                    .eq("altegio_category_id", altegio_cat_id) \
                    .eq("company_id", cpk) \
                    .execute()
                updated += 1
            except Exception:
                pass
        if updated:
            info("products", f"b_product_category titles updated: {updated}")


# =============================================================================
# PHASE 10: RESOURCES  (кабинеты, оборудование)
# GET /resources/{api.cid}
# =============================================================================

def phase10_resources(api: "Altegio", sb: "SB", cpk: int):
    log_phase(10, "Ресурсы → b_resource  [GET /resources/{id}]")
    code, body, ms = api.get(f"/resources/{api.cid}")
    data = safe_data(body)
    api_log("resources", f"/resources/{api.cid}", code, len(data), ms)
    if code != 200 or not body.get("success"):
        err("resources", f"Ошибка API: {code}"); return
    _progress_tick(len(data))

    rows = []
    for d in data:
        rid = safe_int(d.get("id"))
        if not rid: continue
        rows.append({
            "altegio_resource_id": rid,
            "company_id":          cpk,
            "title":               safe_str(d.get("title"), 255),
            "source":              "seed",
            "raw_data":            d,
            "synced_at":           now_iso(),
            "updated_at":          now_iso(),
        })

    rows = _filter_protected_manual(sb, "b_resource", rows,
                                    ["altegio_resource_id","company_id"])
    n, res_ok = sb.upsert_batch("resources", "b_resource", rows,
                                on_conflict="altegio_resource_id,company_id", with_status=True)
    STATS.add("b_resource", fetched=len(data), upserted=n)
    ok("resources", f"Ресурсов: {n}")

    # --- Разворот instances → b_resource_instance (ARCH-028, TASK-004) ---
    inst_rows = []
    for d in data:
        rid = safe_int(d.get("id"))
        if not rid: continue
        raw = d.get("instances")
        if not isinstance(raw, list): continue
        for inst in raw:
            iid = safe_int(inst.get("id")) if isinstance(inst, dict) else None
            if not iid: continue
            inst_rows.append({
                "altegio_instance_id": iid,
                "altegio_resource_id": safe_int(inst.get("resource_id")) or rid,
                "company_id":          cpk,
                "title":               safe_str(inst.get("title"), 255),
                "source":              "seed",
                "raw_data":            inst,
                "synced_at":           now_iso(),
                "updated_at":          now_iso(),
            })
    inst_rows = _filter_protected_manual(sb, "b_resource_instance", inst_rows,
                                         ["altegio_instance_id","company_id"])
    n_ri, inst_ok = sb.upsert_batch("resources", "b_resource_instance", inst_rows,
                                    on_conflict="altegio_instance_id,company_id", with_status=True)
    STATS.add("resource_instance", fetched=len(inst_rows), upserted=n_ri)
    ok("resources", f"Экземпляров ресурсов: {n_ri}")

    # Отложенная базой строка — тоже не чистая запись: место-замена могло не лечь, а прежнее снялось бы.
    clean = DRY_RUN or (res_ok and inst_ok and n == len(rows) and n_ri == len(inst_rows))
    _prune_resources(sb, cpk, body, data, write_ok=clean)


def _salon_today(sb, cpk):
    """Сегодняшний день по часам салона. Пояс не прочитан — заведомо более ранний день (UTC минус
    сутки): так живой считается больше записей, это осторожная сторона."""
    company_row = sb.select_one("b_company", "company_id", cpk)
    salon_tz = _validate_timezone((company_row or {}).get("timezone"))
    if salon_tz:
        from zoneinfo import ZoneInfo
        return datetime.datetime.now(ZoneInfo(salon_tz)).date()
    info("resources", "пояс салона не прочитан — «сегодня» взято заведомо ранним днём (UTC минус сутки)")
    return (datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=1)).date()


def _places_held_by_live_visits(sb, cpk, place_ids):
    """Номера мест из place_ids, которые держит живая запись: день визита — сегодня по часам салона
    или позже, не удалена и не «не пришёл» (пустая отметка — живая). Сбой чтения — исключение."""
    today = _salon_today(sb, cpk).isoformat()
    visits = _read_pages(lambda: sb.client.table("b_visit")
                         .select("altegio_record_id,is_deleted,attendance")
                         .eq("company_id", cpk).gte("visit_date", today), "altegio_record_id")
    live = [v.get("altegio_record_id") for v in visits
            if v.get("is_deleted") is not True and v.get("attendance") != -1]
    held = set()
    for i in range(0, len(live), 500):
        chunk = live[i:i+500]
        rows = _read_pages(lambda: sb.client.table("b_visit_resource")
                           .select("altegio_record_id,altegio_instance_id")
                           .eq("company_id", cpk)
                           .in_("altegio_record_id", chunk)
                           .in_("altegio_instance_id", place_ids),
                           "altegio_record_id", "altegio_instance_id")
        held |= {safe_int(r.get("altegio_instance_id")) for r in rows}
    return held


def _prune_resources(sb, cpk, body, data, write_ok=True):
    """Снимает места и группы мест, которых больше нет у Altegio (ARCH-107, место 3, FR-18 — FR-21).
    Поля «удалено» у таблиц мест нет: строка удаляется; вернулось в Altegio — ближайшая загрузка
    вставит её заново.

    УСЛОВИЯ (любое не выполнено — не снимается НИЧЕГО): полный режим; ответ непуст (отказ Altegio
    отсеян вызывающим); итог meta, если он есть, равен числу групп; у каждой группы разобрался номер;
    обе записи поверх прошли без сбоя и без отложенных строк; наши строки прочитались целиком.

    ИСЧЕЗЛО: группа в ответе со списком мест — наши места этой группы, номеров которых в нём нет
    (пустой список значит «мест нет»); списка нет или он не разобрался — места группы не трогаются;
    группы в ответе нет — все её места и она сама. Место, чей номер назван у любой группы, не
    исчезнувшее: оно могло переехать.

    НЕ СНИМАЕТСЯ и в исчезнувшем: строка не из загрузки; место с держанием живой записи; последнее
    место группы, на которую ссылается услуга (остаётся с меньшим номером); сама группа, пока на неё
    ссылается услуга или у неё осталось место. Связь удалённой услуги ссылкой не считается: её
    строки не снимает никто (_prune_service_links смотрит только услуги из ответа), а сама услуга
    к этой фазе уже помечена. Порядок — места, затем группы без мест."""
    ph = "resources"
    skipped = "снятие исчезнувших мест пропущено — "
    if SYNC_MODE != "full":
        info(ph, skipped + "режим не full")
        return
    if not data:
        try:
            any_place = (sb.client.table("b_resource_instance").select("altegio_instance_id")
                         .eq("company_id", cpk).limit(1).execute().data)
        except Exception as e:
            warn(ph, skipped + f"ответ пуст, а наши места не прочитались: {e}")
            return
        if any_place:
            warn(ph, skipped + "Altegio вернул пустой список, а места у нас есть")
        else:
            note(ph, skipped + "мест нет ни в ответе, ни у нас")
        return
    totals = [t for t in (safe_meta_total(body, k) for k in ("total_count", "count")) if t is not None]
    if any(t != len(data) for t in totals):
        warn(ph, skipped + f"итог ответа {totals} не сошёлся с числом групп в нём ({len(data)})")
        return
    listed: Dict[int, Optional[set]] = {}   # группа из ответа → номера её мест | None (список не разобрался)
    named: set = set()                      # номера мест, названные в ответе любой группой
    for d in data:
        gid = safe_int(d.get("id"))
        if not gid:
            warn(ph, skipped + "у группы в ответе не разобрался номер: кого назвали, неизвестно")
            return
        raw = d.get("instances")
        listed[gid] = _link_ids(raw)
        for el in (raw if isinstance(raw, list) else []):
            iid = safe_int(el.get("id")) if isinstance(el, dict) else safe_int(el)
            if iid:
                named.add(iid)
    if not write_ok:
        warn(ph, skipped + "запись мест прошла со сбоем")
        return
    try:
        groups = _read_pages(lambda: sb.client.table("b_resource")
                             .select("altegio_resource_id,source").eq("company_id", cpk),
                             "altegio_resource_id")
        places = _read_pages(lambda: sb.client.table("b_resource_instance")
                             .select("altegio_instance_id,altegio_resource_id,source").eq("company_id", cpk),
                             "altegio_instance_id")
        dead_services = {safe_int(r.get("altegio_service_id")) for r in _read_pages(
            lambda: sb.client.table("b_service").select("altegio_service_id")
            .eq("company_id", cpk).eq("is_deleted", True), "altegio_service_id")}
        linked = {safe_int(r.get("altegio_resource_id")) for r in _read_pages(
            lambda: sb.client.table("b_service_resource")
            .select("altegio_service_id,altegio_resource_id").eq("company_id", cpk),
            "altegio_service_id", "altegio_resource_id")
            if safe_int(r.get("altegio_service_id")) not in dead_services}
        gone, foreign = [], []              # (место, группа) из загрузки; номера чужих строк
        for r in places:
            iid, gid = safe_int(r.get("altegio_instance_id")), safe_int(r.get("altegio_resource_id"))
            if not iid or not gid or iid in named or (gid in listed and listed[gid] is None):
                continue
            if r.get("source") == "seed":
                gone.append((iid, gid))
            else:
                foreign.append(iid)
        # Записи читаются только когда есть кого снимать.
        held = _places_held_by_live_visits(sb, cpk, [iid for iid, _ in gone]) if gone else set()
    except Exception as e:
        warn(ph, skipped + f"наши строки не прочитались: {e}")
        return

    drop: Dict[int, List[int]] = {}         # группа → снимаемые места
    for iid, gid in gone:
        if iid not in held:
            drop.setdefault(gid, []).append(iid)
    last = []
    for gid, iids in drop.items():
        if gid in linked and len(iids) == sum(1 for r in places if safe_int(r.get("altegio_resource_id")) == gid):
            keep = min(iids)
            iids.remove(keep)
            last.append(keep)
    dropped = {iid for iids in drop.values() for iid in iids}
    occupied = {safe_int(r.get("altegio_resource_id")) for r in places
                if safe_int(r.get("altegio_instance_id")) not in dropped}
    drop_groups, kept_groups = [], {}
    for r in groups:
        gid = safe_int(r.get("altegio_resource_id"))
        if not gid or gid in listed:
            continue
        if r.get("source") != "seed":
            kept_groups.setdefault("строка не из загрузки", []).append(gid)
        elif gid in linked:
            kept_groups.setdefault("на группу ссылается услуга", []).append(gid)
        elif gid in occupied:
            kept_groups.setdefault("у группы остались места", []).append(gid)
        else:
            drop_groups.append(gid)

    for why, iids in (("строка не из загрузки", foreign),
                      ("на месте есть живая запись сегодня или позже", sorted(held)),
                      ("последнее место группы, на которую ссылается услуга", last)):
        if iids:
            warn(ph, f"мест нет в ответе Altegio, но не снято: {len(iids)} — {why} "
                     f"(номера {sorted(iids)[:20]})")
    for why, gids in kept_groups.items():
        warn(ph, f"групп мест нет в ответе Altegio, но не снято: {len(gids)} — {why} "
                 f"(номера {sorted(gids)[:20]})")

    n_places = len(dropped)
    if not n_places and not drop_groups:
        ok(ph, f"снимать нечего (проверено мест {len(places)}, групп {len(groups)})")
        return
    if DRY_RUN:
        dry_log(ph, f"SKIP DELETE b_resource_instance n={n_places}, b_resource n={len(drop_groups)}")
        return

    def delete(table, col, ids):
        t0 = time.monotonic()
        r = (sb.client.table(table).delete()
             .eq("company_id", cpk)
             .eq("source", "seed")
             .in_(col, ids)
             .execute())
        n = len(r.data) if r.data else 0
        sb_log(ph, table, "DELETE", n, (time.monotonic()-t0)*1000)
        return n

    removed, removed_groups, failed = 0, 0, set()
    for gid, iids in sorted(drop.items()):
        iids = sorted(iids)
        for i in range(0, len(iids), 500):
            try:
                removed += delete("b_resource_instance", "altegio_instance_id", iids[i:i+500])
            except Exception as e:
                failed.add(gid)
                err(ph, f"b_resource_instance: снятие мест группы {gid}: {e}")
    drop_groups = sorted(g for g in drop_groups if g not in failed)
    for i in range(0, len(drop_groups), 500):
        try:
            removed_groups += delete("b_resource", "altegio_resource_id", drop_groups[i:i+500])
        except Exception as e:
            err(ph, f"b_resource: снятие групп мест: {e}")
    STATS.add("b_resource_instance_removed", fetched=len(places), upserted=removed)
    STATS.add("b_resource_removed", fetched=len(groups), upserted=removed_groups)
    info(ph, f"снято мест {removed} из {n_places}, групп {removed_groups} из {len(drop_groups)} — "
             f"их нет в ответе Altegio (проверено мест {len(places)}, групп {len(groups)})")


# =============================================================================
# PHASE 11: STORAGES  (склады)
# GET /storages/{api.cid}
# =============================================================================

def phase11_storages(api: "Altegio", sb: "SB", cpk: int):
    log_phase(11, "Склады → b_storage  [GET /storages/{id}]")
    code, body, ms = api.get(f"/storages/{api.cid}")
    data = safe_data(body)
    api_log("storages", f"/storages/{api.cid}", code, len(data), ms)
    if code != 200 or not body.get("success"):
        err("storages", f"Ошибка API: {code}"); return
    _progress_tick(len(data))

    rows = []
    for d in data:
        sid = safe_int(d.get("id"))
        if not sid: continue
        rows.append({
            "altegio_storage_id": sid,
            "company_id":         cpk,
            "title":              safe_str(d.get("title"), 255),
            "for_services":       safe_int(d.get("for_services"), 0),
            "for_sale":           safe_int(d.get("for_sale"),     0),
            "comment":            safe_str(d.get("comment"), 500),
            "raw_data":           d,
            "synced_at":          now_iso(),
            "updated_at":         now_iso(),
        })

    n = sb.upsert_batch("storages", "b_storage", rows,
                        on_conflict="altegio_storage_id,company_id")
    STATS.add("b_storage", fetched=len(data), upserted=n)
    ok("storages", f"Складов: {n}")


# =============================================================================
# PHASE 12: REVIEWS  (отзывы клиентов)
# GET /comments/{api.cid}  — постранично
# =============================================================================

def phase12_reviews(api: "Altegio", sb: "SB", cpk: int):
    log_phase(12, "Отзывы → b_review  [GET /comments/{id}]")
    raw = api.fetch_pages("reviews", f"/comments/{api.cid}", {})
    rows, skipped, early_exit = [], 0, 0
    for d in raw:
        rid = safe_int(d.get("id"))
        if not rid: skipped += 1; continue
        review_date = parse_date(d.get("date"))
        if _LAST_SYNC_AT and review_date and review_date < _LAST_SYNC_AT[:10]:
            early_exit += 1; continue
        rows.append({
            "altegio_review_id":  rid,
            "company_id":         cpk,
            "review_type":        safe_int(d.get("type")),
            "altegio_master_id":  safe_int(d.get("master_id")),
            "master_name":        safe_str(d.get("master_name") or d.get("masterName"), 255),
            "review_text":        d.get("text"),
            "review_date":        review_date,
            "rating":             safe_int(d.get("rating")),
            "altegio_user_id":    safe_int(d.get("user_id")),
            "username":           safe_str(d.get("username"), 255),
            "altegio_record_id":  safe_int(d.get("record_id")),
            "raw_data":           d,
            "synced_at":          now_iso(),
            "updated_at":         now_iso(),
        })

    if early_exit:
        info("reviews", f"Ранний выход: пропущено {early_exit} старых отзывов")
    n = sb.upsert_batch("reviews", "b_review", rows,
                        on_conflict="altegio_review_id,company_id")
    STATS.add("b_review", fetched=len(raw), upserted=n, skipped=skipped+early_exit)
    ok("reviews", f"Отзывов: {n}  (пропущено: {skipped}, старых: {early_exit})")


# =============================================================================
# PHASE 13: STORAGE TRANSACTIONS  (движение товаров)
# GET /storages/transactions/{api.cid}  — постранично, инкрементально
# =============================================================================

def phase13_storage_transactions(api: "Altegio", sb: "SB", cpk: int):
    log_phase(13, "Складские транзакции → b_storage_transaction  [GET /storages/transactions/{id}]")

    base_params: Dict = {}
    if DATE_FROM: base_params["start_date"] = DATE_FROM
    if DATE_TO:   base_params["end_date"]   = DATE_TO

    raw = api.fetch_pages("stx", f"/storages/transactions/{api.cid}", base_params)
    rows, skipped = [], 0

    for d in raw:
        tid = safe_int(d.get("id"))
        if not tid: skipped += 1; continue

        # Вложенные объекты.
        # ЖИВЫЕ ИМЕНА ПОЛЕЙ (ARCH-048 FR-25, решение владельца «Склад» 31; блок 2.3
        # серии webhook_kinds). Altegio несёт товар полем good{id,title}, единицу —
        # unit{id,title,short_title}, сумму — cost (форма снята живьём,
        # knowledge/ALTEGIO_RECORDS_API.md §E.2, goods_operations_*). Прежние имена
        # product, unit.short, cost_total/total_cost Altegio не шлёт — из-за них
        # у всех складских движений товар, единица и сумма лежали пустыми. Они
        # оставлены запасными: берутся, только если живого поля нет.
        good     = d.get("good")     or {}
        if not isinstance(good, dict) or not good:
            good = d.get("product")  or {}
        good     = good if isinstance(good, dict) else {}
        storage  = d.get("storage")  or {}
        master   = d.get("master")   or {}
        unit     = d.get("unit")     or {}
        unit     = unit if isinstance(unit, dict) else {}
        cost_raw = d.get("cost")
        if cost_raw in (None, "", "null"):
            cost_raw = d.get("cost_total") or d.get("total_cost")

        rows.append({
            "altegio_stx_id":     tid,
            "company_id":         cpk,
            "document_id":        safe_int(d.get("document_id")),
            "altegio_product_id": safe_int(good.get("id")),
            "product_title":      safe_str(good.get("title"), 255),
            "altegio_storage_id": safe_int((storage if isinstance(storage, dict) else {}).get("id")),
            "storage_title":      safe_str((storage if isinstance(storage, dict) else {}).get("title"), 255),
            "altegio_master_id":  safe_int((master  if isinstance(master,  dict) else {}).get("id")),
            "master_name":        safe_str((master  if isinstance(master,  dict) else {}).get("title"), 255),
            "amount":             safe_float(d.get("amount")),
            "unit_id":            safe_int(unit.get("id")),
            "unit_short":         safe_str(unit.get("short_title") or unit.get("short"), 20),
            "cost_per_unit":      safe_float(d.get("cost_per_unit") or d.get("unit_cost")),
            "cost_total":         safe_float(cost_raw),
            "operation_type":     safe_str(d.get("type") or d.get("operation_type"), 50),
            "tx_date":            parse_date(d.get("date") or d.get("create_date")),
            "raw_data":           d,
            "synced_at":          now_iso(),
            "updated_at":         now_iso(),
        })

    n = sb.upsert_batch("stx", "b_storage_transaction", rows,
                        on_conflict="altegio_stx_id,company_id")
    STATS.add("b_storage_transaction", fetched=len(raw), upserted=n, skipped=skipped)
    ok("stx", f"Складских транзакций: {n}")


# =============================================================================
# PHASE 14: STAFF SCHEDULE  (рабочие интервалы)
# GET /company/{api.cid}/staff/schedule
#   start_date / end_date  — обязательны
#   include[]=busy_intervals,off_day_type
# Синхронизируем: DATE_FROM - SCHEDULE_DAYS_HISTORY ... DATE_TO + DAYS_AHEAD
# =============================================================================

def phase14_staff_schedule(api: "Altegio", sb: "SB", cpk: int):
    log_phase(14, "Расписание → b_staff_schedule  [GET /company/{id}/staff/schedule]")

    today   = datetime.date.today()
    d_from  = today - datetime.timedelta(days=SCHEDULE_DAYS_HISTORY)
    d_to    = today + datetime.timedelta(days=DAYS_AHEAD)

    params = {
        "start_date": d_from.isoformat(),
        "end_date":   d_to.isoformat(),
        # off_day_type — тип выходного; busy_intervals — занятость мастера от
        # Altegio (raw_data_sunset B1, решение 2.2): пока лишь копится в raw_data
        # как лог, нормализация занятости отложена до появления потребителя.
        "include[]":  "off_day_type,busy_intervals",
    }
    code, body, ms = api.get(f"/company/{api.cid}/staff/schedule", params)
    data = safe_data(body)
    api_log("schedule", f"/company/{api.cid}/staff/schedule", code, len(data), ms)

    if code != 200 or not body.get("success"):
        err("schedule", f"Ошибка API: {code}"); return
    _progress_tick(len(data))

    rows, interval_rows, skipped = [], [], 0
    for interval in data:
        # Структура ответа: [{staff_id, date, from_time, to_time, ...}, ...]
        # или [{id (staff_id), schedule: [{date, from, to, ...}]}]
        # Normalise both formats:
        if "staff_id" in interval or "master_id" in interval:
            # flat format
            staff_id = safe_int(interval.get("staff_id") or interval.get("master_id"))
            if not staff_id: skipped += 1; continue
            rows.append(_sched_row(cpk, staff_id, interval))
            interval_rows.extend(_sched_interval_rows(cpk, staff_id, interval))
        elif "id" in interval and "schedule" in interval:
            # nested format: {id: staff_id, schedule: [{date, from, to},...]}
            staff_id = safe_int(interval.get("id"))
            if not staff_id: skipped += 1; continue
            for day in (interval.get("schedule") or []):
                rows.append(_sched_row(cpk, staff_id, day))
                interval_rows.extend(_sched_interval_rows(cpk, staff_id, day))
        else:
            # Unknown format — store as-is keyed by first date-like field
            staff_id = safe_int(interval.get("id") or interval.get("staff_id"))
            if staff_id:
                rows.append(_sched_row(cpk, staff_id, interval))
                interval_rows.extend(_sched_interval_rows(cpk, staff_id, interval))
            else:
                skipped += 1

    # Повторы ключа сводятся (серия data_altegio, блок 1): одна пачка записи поверх с двумя
    # строками одного ключа падает целиком. Последняя строка ключа побеждает.
    rows = _dedupe_rows(rows, ("altegio_staff_id", "schedule_date"))
    interval_rows = _intervals_of_days(cpk, rows)
    # Мастера ответа: кого Altegio вернул хоть одним днём. Уволенного он не отдаёт вовсе,
    # и прошлого тоже (живая проба 2026-11-22, doc/series-debrief/data_altegio.md).
    answer_staff = {r["altegio_staff_id"] for r in rows if r.get("altegio_staff_id")}

    n, days_ok = sb.upsert_batch("schedule", "b_staff_schedule", rows,
                                 on_conflict="company_id,altegio_staff_id,schedule_date",
                                 with_status=True)
    STATS.add("b_staff_schedule", fetched=len(data), upserted=n, skipped=skipped)
    ok("schedule", f"Интервалов расписания: {n}  (период: {d_from}..{d_to})")

    # Снятые дни (ARCH-048 FR-26, решение владельца «Снятый день в выгрузке» 51):
    # только ПОСЛЕ записи дней и только при целом ответе — сбой чтения выше уже
    # вернул фазу до этого места. Прошлые дни мастера, которого нет во всём ответе, не
    # снимаются (ответ владельца 11 блока 1 серии data_altegio).
    _drop_vanished_schedule_days(sb, cpk, rows, d_from, d_to,
                                 write_failed=not days_ok,
                                 skipped=skipped, today=today,
                                 answer_staff=answer_staff)

    # Зеркало интервалов (raw_data_sunset B1): по строке на окно, разрывные смены
    # полностью. Серия data_altegio, блок 1: сперва запись свежих окон поверх
    # (upsert по uq_b_sched_int — пограничные дни вне окна, которые Altegio тоже
    # отдаёт, не роняют пачку: ami_booking_reliability Block 5), ПОТОМ снятие лишних —
    # и только после записи без сбоя, при непустом и целиком разобранном ответе.
    # Прежде окно сперва стиралось целиком: сорванная пачка или пустой ответ с успехом
    # оставляли салон без часов на 91 день. Лишнее окно — пара «мастер + день + номер
    # окна» окна выгрузки, которой нет в свежем ответе: так снимаются окна дня, ставшего
    # выходным, и снятого дня; прошлые дни мастера, которого нет во всём ответе, — нет.
    ni, ints_ok = sb.upsert_batch("schedule", "b_staff_schedule_interval", interval_rows,
                                  on_conflict="company_id,altegio_staff_id,schedule_date,ord",
                                  with_status=True)
    STATS.add("b_staff_schedule_interval", upserted=ni)
    _prune_schedule_intervals("schedule", sb, cpk, interval_rows, d_from, d_to,
                              write_ok=ints_ok, answer_rows=len(rows), skipped=skipped,
                              undated=sum(1 for r in rows if not r.get("schedule_date")),
                              today=today, answer_staff=answer_staff)


def _dedupe_rows(rows, key_cols):
    """Сводит строки с одним ключом в одну — последняя побеждает, порядок первых появлений
    сохраняется (серия data_altegio, блок 1)."""
    out: Dict[tuple, dict] = {}
    for r in rows:
        out[tuple(r.get(k) for k in key_cols)] = r
    return list(out.values())


def _intervals_of_days(cpk, day_rows):
    """Окна часов строятся из той копии дня, что победила в сведённых строках дней
    (raw_data строки — словарь дня ответа): день, пришедший в ответе несколько раз, даёт
    окна ровно своей последней копии, а не смесь копий, — в том числе когда последняя
    копия пришла без окон (серия data_altegio, блок 1)."""
    out = []
    for r in day_rows:
        staff = r.get("altegio_staff_id")
        d = r.get("raw_data")
        if staff and isinstance(d, dict):
            out.extend(_sched_interval_rows(cpk, staff, d))
    return out


def _keeps_past_of_absent(staff_id, day, today, answer_staff):
    """Правило ответа владельца 11 блока 1 серии data_altegio: мастер, которого нет во всём
    ответе Altegio (уволенный — Altegio не отдаёт его дней вовсе, и прошлых тоже), сохраняет
    у нас прошлые дни — строки и окна; его будущие дни (с сегодняшнего) снимаются, как
    прежде. Мастер, который в ответе есть, — ответ правда о его днях. today=None —
    правило не действует (прежнее поведение)."""
    if today is None or answer_staff is None:
        return False
    return staff_id not in answer_staff and str(day)[:10] < today.isoformat()


def _prune_schedule_intervals(ph, sb, cpk, interval_rows, d_from, d_to, write_ok=True,
                              answer_rows=0, skipped=0, undated=0, today=None,
                              answer_staff=None):
    """Снимает окна часов окна [d_from..d_to], которых нет в свежем ответе (серия
    data_altegio, блок 1). Зовётся ПОСЛЕ записи свежих окон поверх.

    ГАРДЫ (любой не выполнен — не снимается НИЧЕГО):
      1. запись окон прошла без сбоя (write_ok);
      2. ответ непуст (answer_rows) — пустой ответ с успехом на непустое расписание стёр
         бы часы салона разом;
      3. ответ разобран целиком: ни одной строки без мастера (skipped) или без дня (undated);
      4. наши окна прочитались целиком.
    Не снимаются: окна вне окна дат (пограничные дни ответа пишутся только поверх) и
    прошлые окна мастера, которого нет во всём ответе (_keeps_past_of_absent)."""
    if not write_ok:
        warn(ph, "лишние окна: пропущено — запись окон прошла со сбоем, прежние окна оставлены")
        return
    if skipped or undated:
        warn(ph, f"лишние окна: пропущено — ответ разобран не целиком "
                 f"(без мастера {skipped}, без дня {undated})")
        return
    if not answer_rows:
        note(ph, "лишние окна: пропущено — ответ Altegio пуст, стирать часы по пустому "
                 "ответу нельзя")
        return
    lo, hi = d_from.isoformat(), d_to.isoformat()
    fresh = {(r["altegio_staff_id"], str(r["schedule_date"])[:10], r["ord"]) for r in interval_rows}
    ours, offset, PAGE = set(), 0, 1000
    try:
        while True:
            t0 = time.monotonic()
            r = (sb.client.table("b_staff_schedule_interval")
                 .select("altegio_staff_id,schedule_date,ord")
                 .eq("company_id", cpk)
                 .gte("schedule_date", lo)
                 .lte("schedule_date", hi)
                 .order("altegio_staff_id")
                 .order("schedule_date")
                 .order("ord")
                 .range(offset, offset + PAGE - 1)
                 .execute())
            got = r.data or []
            sb_log(ph, "b_staff_schedule_interval", "SELECT", len(got), (time.monotonic()-t0)*1000)
            for row in got:
                sid = safe_int(row.get("altegio_staff_id"))
                day = str(row.get("schedule_date") or "")[:10]
                o = safe_int(row.get("ord"), None)
                if sid and len(day) == 10 and o is not None:
                    ours.add((sid, day, o))
            if len(got) < PAGE:
                break
            offset += PAGE
    except Exception as e:
        warn(ph, f"лишние окна: пропущено — окна окна дат не прочитались: {e}")
        return
    stale = [k for k in ours - fresh if not _keeps_past_of_absent(k[0], k[1], today, answer_staff)]
    kept_absent = len(ours - fresh) - len(stale)
    if not stale:
        ok(ph, f"лишние окна: нет (проверено {len(ours)}, сохранено прошлых окон мастеров "
               f"вне ответа {kept_absent}, окно {lo}..{hi}, company={cpk})")
        return
    if DRY_RUN:
        dry_log(ph, f"SKIP DELETE b_staff_schedule_interval лишних окон n={len(stale)}")
        return
    groups: Dict[tuple, List[str]] = {}
    for sid, day, o in stale:
        groups.setdefault((sid, o), []).append(day)
    removed = 0
    for (sid, o), days in sorted(groups.items()):
        days = sorted(days)
        for i in range(0, len(days), 500):
            chunk = days[i:i+500]
            t0 = time.monotonic()
            try:
                r = (sb.client.table("b_staff_schedule_interval").delete()
                     .eq("company_id", cpk)
                     .eq("altegio_staff_id", sid)
                     .eq("ord", o)
                     .gte("schedule_date", lo)
                     .lte("schedule_date", hi)
                     .in_("schedule_date", chunk)
                     .execute())
                n = len(r.data) if r.data else 0
                removed += n
                sb_log(ph, "b_staff_schedule_interval", "DELETE", n, (time.monotonic()-t0)*1000)
            except Exception as e:
                err(ph, f"лишние окна: удаление мастер={sid}: {e}")
    STATS.add(f"{ph}_intervals_dropped", fetched=len(ours), upserted=removed)
    info(ph, f"лишние окна: снято {removed} из {len(stale)}, которых нет в ответе Altegio; "
             f"сохранено прошлых окон мастеров вне ответа {kept_absent} "
             f"(окно {lo}..{hi}, company={cpk})")


def _drop_vanished_schedule_days(sb, cpk, rows, d_from, d_to, write_failed=False,
                                 skipped=0, today=None, answer_staff=None):
    """Убирает из b_staff_schedule пары «мастер + день» окна выгрузки салона,
    которых Altegio в этом ответе больше не вернул (ARCH-048 FR-26, решение
    владельца «Снятый день в выгрузке» 51; блок 2.3 серии webhook_kinds).

    ЗАЧЕМ. Фаза пишет дни поверх (UPSERT), а день, снятый в Altegio («Убрать рабочие
    дни»), из ответа просто исчезает — и строка у нас оставалась рабочим днём
    навсегда. Окна снятого дня в b_staff_schedule_interval снимает соседняя
    _prune_schedule_intervals (после записи свежих окон). Эта функция делает снятый день
    согласованным и во второй таблице — строки дня тоже нет.

    ПРОШЛОЕ УШЕДШЕГО МАСТЕРА (ответ владельца 11 блока 1 серии data_altegio): пары
    мастера, которого нет во всём ответе, в днях до сегодняшнего не снимаются — Altegio
    не отдаёт дней уволенного мастера вовсе (живая проба 2026-11-22).

    ГРАНИЦЫ. Только этот салон (company_id), только дни внутри окна [d_from..d_to]
    включительно — пограничные дни, которые Altegio отдаёт за краем окна, не
    трогаются. Дни, заведённые руками в редакторе данных у салона с Altegio, в окне
    тоже уйдут — это названо в ARCH-048, раздел «Починки выгрузки».

    ГАРДЫ (любой не выполнен → не удаляем НИЧЕГО):
      1. запись дней прошла без ошибки (write_failed=False);
      2. ответ разобран целиком: ни одна строка ответа не отброшена (skipped — строки
         без номера мастера) и у каждой строки есть день — иначе пара, которую
         Altegio вернул, но мы не разобрали, сошла бы за снятую;
      3. ответ непуст — пустой ответ на непустое расписание гасил бы весь график
         салона разом (зеркало гарда 3 сверки справочников reconcile_vanished);
      4. наше расписание окна прочиталось целиком."""
    ph = "schedule"
    if write_failed:
        warn(ph, "снятые дни: пропущено — запись дней прошла с ошибкой")
        return
    if skipped:
        warn(ph, f"снятые дни: пропущено — в ответе {skipped} строк без номера мастера, "
                 f"ответ разобран не целиком")
        return
    if not rows:
        note(ph, "снятые дни: пропущено — ответ Altegio пуст, гасить график по пустому "
                 "ответу нельзя")
        return
    if any(not r.get("schedule_date") for r in rows):
        warn(ph, "снятые дни: пропущено — в ответе есть строка без разобранного дня")
        return

    lo, hi = d_from.isoformat(), d_to.isoformat()
    seen = {(r["altegio_staff_id"], str(r["schedule_date"])[:10]) for r in rows}

    ours, offset, PAGE = set(), 0, 1000
    try:
        while True:
            t0 = time.monotonic()
            r = (sb.client.table("b_staff_schedule")
                 .select("altegio_staff_id,schedule_date")
                 .eq("company_id", cpk)
                 .gte("schedule_date", lo)
                 .lte("schedule_date", hi)
                 .order("altegio_staff_id")
                 .order("schedule_date")
                 .range(offset, offset + PAGE - 1)
                 .execute())
            got = r.data or []
            sb_log(ph, "b_staff_schedule", "SELECT", len(got), (time.monotonic()-t0)*1000)
            for row in got:
                sid = safe_int(row.get("altegio_staff_id"))
                day = str(row.get("schedule_date") or "")[:10]
                if sid and len(day) == 10:
                    ours.add((sid, day))
            if len(got) < PAGE:
                break
            offset += PAGE
    except Exception as e:
        warn(ph, f"снятые дни: пропущено — расписание окна не прочиталось: {e}")
        return

    # Прошлые дни мастера, которого нет во всём ответе, не снимаются (ответ владельца 11
    # блока 1 серии data_altegio): Altegio не отдаёт дней уволенного мастера вовсе, и без
    # этого правила ночь стирала бы последние 30 дней его работы при живых визитах.
    vanished_all = ours - seen
    vanished = {p for p in vanished_all if not _keeps_past_of_absent(p[0], p[1], today, answer_staff)}
    kept_absent = len(vanished_all) - len(vanished)
    if kept_absent:
        info(ph, f"снятые дни: сохранено {kept_absent} прошлых дней мастеров, которых нет "
                 f"во всём ответе Altegio (company={cpk})")
    if not vanished:
        ok(ph, f"снятые дни: нет (проверено {len(ours)} пар, окно {lo}..{hi}, company={cpk})")
        return
    if DRY_RUN:
        dry_log(ph, f"SKIP DELETE b_staff_schedule снятых пар n={len(vanished)}")
        return

    by_staff: Dict[int, List[str]] = {}
    for sid, day in vanished:
        by_staff.setdefault(sid, []).append(day)
    removed = 0
    for sid, days in sorted(by_staff.items()):
        days = sorted(days)
        for i in range(0, len(days), 500):
            chunk = days[i:i+500]
            t0 = time.monotonic()
            try:
                r = (sb.client.table("b_staff_schedule").delete()
                     .eq("company_id", cpk)
                     .eq("altegio_staff_id", sid)
                     .gte("schedule_date", lo)
                     .lte("schedule_date", hi)
                     .in_("schedule_date", chunk)
                     .execute())
                n = len(r.data) if r.data else 0
                removed += n
                sb_log(ph, "b_staff_schedule", "DELETE", n, (time.monotonic()-t0)*1000)
            except Exception as e:
                err(ph, f"снятые дни: удаление мастер={sid}: {e}")
    STATS.add("b_staff_schedule_dropped", fetched=len(ours), upserted=removed)
    info(ph, f"снятые дни: убрано {removed} из {len(vanished)} пар «мастер + день», "
             f"которых Altegio не вернул (окно {lo}..{hi}, company={cpk})")


def _sched_row(cpk: int, staff_id: int, d: dict) -> dict:
    """Формирует строку b_staff_schedule из словаря интервала."""
    # Пробуем разные имена полей (API может использовать from/to или from_time/to_time)
    from_t = d.get("from") or d.get("from_time") or d.get("time_from")
    to_t   = d.get("to")   or d.get("to_time")   or d.get("time_to")
    # Altegio may return times inside slots[] array instead of top-level fields
    slots = d.get("slots")
    if (not from_t or not to_t) and isinstance(slots, list) and len(slots) > 0:
        first_slot = slots[0]
        from_t = from_t or first_slot.get("from") or first_slot.get("from_time")
        to_t   = to_t   or first_slot.get("to")   or first_slot.get("to_time")
    date   = parse_date(d.get("date") or d.get("day"))
    # Рабочий день = есть from_time, или явно помечен
    is_work = bool(from_t) if from_t is not None else (d.get("is_working") is not False)
    return {
        "company_id":       cpk,
        "altegio_staff_id": staff_id,
        "schedule_date":    date,
        "from_time":        str(from_t)[:8] if from_t else None,
        "to_time":          str(to_t)[:8]   if to_t   else None,
        "is_work_day":      is_work,
        "off_day_type":     safe_int(d.get("off_day_type") or d.get("day_off_type")),
        "raw_data":         d,
        "synced_at":        now_iso(),
        "updated_at":       now_iso(),
    }


def _sched_interval_rows(cpk: int, staff_id: int, d: dict) -> list:
    """raw_data_sunset B1: нормализует ВСЕ рабочие окна дня в строки
    b_staff_schedule_interval (по строке на окно). Разрывная смена
    (10:00-14:00 + 16:00-20:00) = две строки, а не первый слот, как в
    колонках from_time/to_time. Источник — slots[]; если slots нет, но есть
    плоские from/to — одно окно. Выходные/без окон → пустой список."""
    date = parse_date(d.get("date") or d.get("day"))
    if date is None:
        return []
    pairs = []
    slots = d.get("slots")
    if isinstance(slots, list) and len(slots) > 0:
        for slot in slots:
            if not isinstance(slot, dict):
                continue
            f = slot.get("from") or slot.get("from_time")
            t = slot.get("to")   or slot.get("to_time")
            if f and t:
                pairs.append((f, t))
    else:
        f = d.get("from") or d.get("from_time") or d.get("time_from")
        t = d.get("to")   or d.get("to_time")   or d.get("time_to")
        if f and t:
            pairs.append((f, t))
    rows = []
    for ord_i, (f, t) in enumerate(pairs):
        rows.append({
            "company_id":       cpk,
            "altegio_staff_id": staff_id,
            "schedule_date":    date,
            "ord":              ord_i,
            "from_time":        str(f)[:8],
            "to_time":          str(t)[:8],
            "synced_at":        now_iso(),
            "updated_at":       now_iso(),
        })
    return rows


def _parse_schedule_intervals(data, cpk: int):
    """Парсит ответ Altegio /staff/schedule в строки b_staff_schedule.
    Поддерживает оба известных формата: flat и nested.
    Возвращает (rows, interval_rows, skipped) — interval_rows наполняют
    дочернее зеркало b_staff_schedule_interval (raw_data_sunset B1).
    """
    rows, interval_rows, skipped = [], [], 0
    for interval in data:
        if "staff_id" in interval or "master_id" in interval:
            staff_id = safe_int(interval.get("staff_id") or interval.get("master_id"))
            if not staff_id:
                skipped += 1
                continue
            rows.append(_sched_row(cpk, staff_id, interval))
            interval_rows.extend(_sched_interval_rows(cpk, staff_id, interval))
        elif "id" in interval and "schedule" in interval:
            staff_id = safe_int(interval.get("id"))
            if not staff_id:
                skipped += 1
                continue
            for day in (interval.get("schedule") or []):
                rows.append(_sched_row(cpk, staff_id, day))
                interval_rows.extend(_sched_interval_rows(cpk, staff_id, day))
        else:
            staff_id = safe_int(interval.get("id") or interval.get("staff_id"))
            if staff_id:
                rows.append(_sched_row(cpk, staff_id, interval))
                interval_rows.extend(_sched_interval_rows(cpk, staff_id, interval))
            else:
                skipped += 1
    return rows, interval_rows, skipped


# =============================================================================
# PHASE 14b: STAFF SCHEDULE HISTORY  (самовосстанавливающаяся догрузка истории)
# Только в ночном (SYNC_MODE=full), после phase14_staff_schedule.
# Логика:
#   1) Замер: MIN(visit_date) и MIN(schedule_date) для company_id (миллисекунды).
#   2) Если расписание уже покрывает историю визитов — пропуск, ноль API-запросов.
#   3) Если есть дырка — догрузить расписание от самого раннего визита (но не глубже
#      SCHEDULE_HISTORY_MAX_DAYS) до дня перед началом окна phase14.
#   4) Чанками по 31 дню, UPSERT по (company_id, altegio_staff_id, schedule_date).
#   5) Серия data_altegio, блок 1: ещё и дырки посередине истории — признаки в комментарии
#      «Куски догрузки» внутри функции; окна — запись поверх, потом снятие лишних, как в фазе 14.
# После первой успешной догрузки следующие ночи увидят, что дырки нет, и пропустят фазу.
# =============================================================================

def phase14b_staff_schedule_history(api: "Altegio", sb: "SB", cpk: int):
    if not SCHEDULE_HISTORY_BACKFILL_ENABLED:
        return
    if SYNC_MODE != "full":
        return

    log_phase("14b", "Догрузка истории расписания (если есть дырка)")

    # Замер: самые ранние даты визита и расписания у компании
    try:
        r_v = (sb.client.table("b_visit")
               .select("visit_date")
               .eq("company_id", cpk)
               .order("visit_date", desc=False)
               .limit(1).execute())
        r_s = (sb.client.table("b_staff_schedule")
               .select("schedule_date")
               .eq("company_id", cpk)
               .order("schedule_date", desc=False)
               .limit(1).execute())
    except Exception as e:
        warn("schedule_history", f"Не удалось снять замер MIN: {e}")
        return

    visit_min_raw = (r_v.data[0].get("visit_date") if r_v.data else None)
    schedule_min_raw = (r_s.data[0].get("schedule_date") if r_s.data else None)

    if not visit_min_raw:
        info("schedule_history", "Визитов нет — догружать нечего")
        return

    today = datetime.date.today()
    try:
        visit_min_d = datetime.date.fromisoformat(str(visit_min_raw)[:10])
    except ValueError:
        warn("schedule_history", f"Некорректный visit_min={visit_min_raw}")
        return

    schedule_min_d = None
    if schedule_min_raw:
        try:
            schedule_min_d = datetime.date.fromisoformat(str(schedule_min_raw)[:10])
        except ValueError:
            warn("schedule_history", f"Некорректный schedule_min={schedule_min_raw}")

    # Горизонт догрузки — не глубже контракта первичного импорта
    max_depth = today - datetime.timedelta(days=SCHEDULE_HISTORY_MAX_DAYS)
    d_from = max(visit_min_d, max_depth)

    # Верхняя граница — день перед началом окна phase14 (чтобы не дублировать)
    schedule_window_start = today - datetime.timedelta(days=SCHEDULE_DAYS_HISTORY)
    hist_end = schedule_window_start - datetime.timedelta(days=1)
    chunk_days = 31

    # Куски догрузки (серия data_altegio, блок 1): прежняя дырка до раннего края —
    # от раннего визита до дня перед первым днём расписания — и дырка посередине истории:
    # кусок по 31 дню между первым днём расписания и окном фазы 14, в котором у НЫНЕШНИХ
    # мастеров (не уволены, не удалены) либо есть визиты, а строк расписания нет ни одной,
    # либо есть рабочие дни с часами (from_time есть: выходной, пришедший пустыми окнами,
    # тоже помечен рабочим), а окон часов нет ни одного. Так кусок, у которого прошлой ночью
    # сорвалась запись дней или окон, догружается следующей, а не теряется навсегда.
    # Почему только нынешние мастера: Altegio за прошлое отдаёт только их (живая проба
    # 2026-11-22), и кусок, где работали одни ушедшие, переспрашивался бы каждую ночь
    # без пользы. Не ловится: кусок, где сорвалась одна пачка из нескольких, — строки
    # в нём уже есть.
    spans = []
    lead_end = (schedule_min_d - datetime.timedelta(days=1)) if schedule_min_d is not None else hist_end
    lead_end = min(lead_end, hist_end)
    cur = d_from
    while cur <= lead_end:
        end = min(cur + datetime.timedelta(days=chunk_days - 1), lead_end)
        spans.append((cur, end, "до раннего края"))
        cur = end + datetime.timedelta(days=1)
    if schedule_min_d is not None:
        try:
            r_e = (sb.client.table("b_employee").select("altegio_staff_id")
                   .eq("company_id", cpk).eq("is_active", True).eq("is_deleted", False)
                   .execute())
            current = sorted({safe_int(x.get("altegio_staff_id")) for x in (r_e.data or [])
                              if safe_int(x.get("altegio_staff_id"))})
        except Exception as e:
            warn("schedule_history", f"дырка посередине: мастера салона не прочитались: {e}")
            current = []
        cur = max(schedule_min_d, d_from)
        while current and cur <= hist_end:
            end = min(cur + datetime.timedelta(days=chunk_days - 1), hist_end)
            lo, hi = cur.isoformat(), end.isoformat()
            try:
                hole = False
                v = (sb.client.table("b_visit").select("visit_date")
                     .eq("company_id", cpk).in_("altegio_staff_id", current)
                     .gte("visit_date", lo).lte("visit_date", hi).limit(1).execute())
                sch = (sb.client.table("b_staff_schedule").select("schedule_date")
                       .eq("company_id", cpk).in_("altegio_staff_id", current)
                       .gte("schedule_date", lo).lte("schedule_date", hi).limit(1).execute())
                if (v.data or []) and not (sch.data or []):
                    hole = True
                elif sch.data:
                    work = (sb.client.table("b_staff_schedule").select("schedule_date")
                            .eq("company_id", cpk).in_("altegio_staff_id", current)
                            .eq("is_work_day", True).gte("from_time", "00:00:00")
                            .gte("schedule_date", lo).lte("schedule_date", hi).limit(1).execute())
                    if work.data:
                        win = (sb.client.table("b_staff_schedule_interval").select("schedule_date")
                               .eq("company_id", cpk).in_("altegio_staff_id", current)
                               .gte("schedule_date", lo).lte("schedule_date", hi).limit(1).execute())
                        hole = not (win.data or [])
            except Exception as e:
                warn("schedule_history", f"дырка посередине: поиск прерван на {lo}..{hi}: {e}")
                break
            if hole:
                spans.append((cur, end, "посередине"))
            cur = end + datetime.timedelta(days=1)

    if not spans:
        info("schedule_history",
             f"Дырки нет (visit_min={visit_min_d}, schedule_min={schedule_min_d}) — пропуск")
        return

    info("schedule_history",
         f"Дырок: {len(spans)} кусков ({spans[0][0]}..{spans[-1][1]}, visit_min={visit_min_d}, "
         f"schedule_min={schedule_min_d}) — догружаем")

    total_fetched = 0
    total_upserted = 0
    total_skipped = 0
    chunks = 0

    for cur, end, kind in spans:
        params = {
            "start_date": cur.isoformat(),
            "end_date":   end.isoformat(),
            "include[]":  "off_day_type,busy_intervals",
        }
        code, body, ms = api.get(f"/company/{api.cid}/staff/schedule", params)
        data = safe_data(body)
        api_log("schedule_history",
                f"/company/{api.cid}/staff/schedule [{cur}..{end}] {kind}",
                code, len(data), ms)

        if code != 200 or not body.get("success"):
            # Ничего не стирается; кусок останется дыркой и догрузится следующей ночью.
            warn("schedule_history", f"Чанк {cur}..{end} — HTTP {code}, пропускаем до следующей ночи")
        else:
            rows, interval_rows, skipped = _parse_schedule_intervals(data, cpk)
            rows = _dedupe_rows(rows, ("altegio_staff_id", "schedule_date"))
            interval_rows = _intervals_of_days(cpk, rows)
            total_fetched += len(data)
            total_skipped += skipped
            n, _ = sb.upsert_batch("schedule_history", "b_staff_schedule", rows,
                                   on_conflict="company_id,altegio_staff_id,schedule_date",
                                   with_status=True)
            total_upserted += n
            # Зеркало интервалов (raw_data_sunset B1). Серия data_altegio, блок 1: запись
            # поверх (upsert по uq_b_sched_int — пограничный день вне чанка не роняет пачку,
            # ami_booking_reliability Block 5), потом снятие лишних — тем же порядком и
            # теми же гардами, что в фазе 14. Весь кусок — прошлое, поэтому окна мастера,
            # которого в ответе куска нет, не трогаются (ответ владельца 11 блока 1).
            ni, ints_ok = sb.upsert_batch("schedule_history", "b_staff_schedule_interval",
                                          interval_rows,
                                          on_conflict="company_id,altegio_staff_id,schedule_date,ord",
                                          with_status=True)
            _prune_schedule_intervals("schedule_history", sb, cpk, interval_rows, cur, end,
                                      write_ok=ints_ok, answer_rows=len(rows), skipped=skipped,
                                      undated=sum(1 for r in rows if not r.get("schedule_date")),
                                      today=today,
                                      answer_staff={r["altegio_staff_id"] for r in rows
                                                    if r.get("altegio_staff_id")})
            _progress_tick(len(data))

        chunks += 1

    STATS.add("b_staff_schedule",
              fetched=total_fetched, upserted=total_upserted, skipped=total_skipped)
    ok("schedule_history",
       f"Догружено: {total_upserted} строк за {chunks} чанков (fetched={total_fetched}, skipped={total_skipped})")


# =============================================================================
# PHASE 15: CLIENT LOYALTY  (per-client: абонементы, сертификаты, депозиты)
# Включается только при SYNC_CLIENT_LOYALTY=1
# Обходит всех клиентов из b_client и запрашивает для каждого:
#   /company/{api.cid}/client/{id}/loyalty/abonements
#   /company/{api.cid}/client/{id}/loyalty/certificates
#   /company/{api.cid}/client/{id}/loyalty/deposits
# ВНИМАНИЕ: это N_clients × 3 запросов — запускать реже (раз в день)
# =============================================================================

def phase15_client_loyalty(api: "Altegio", sb: "SB", cpk: int):
    log_phase(15, "Лояльность клиентов → b_client_loyalty  [per-client]")

    if not CLIENT_LOYALTY:
        info("loyalty", "Пропуск: SYNC_CLIENT_LOYALTY=0  (установи =1 для включения)")
        return

    # Получаем список altegio_client_id из нашей БД
    try:
        t0 = time.monotonic()
        r  = sb.client.table("b_client")                .select("altegio_client_id")                .eq("company_id", cpk)                .execute()
        ms = (time.monotonic()-t0)*1000
        client_ids = [row["altegio_client_id"] for row in (r.data or []) if row.get("altegio_client_id")]
        sb_log("loyalty", "b_client", "SELECT", len(client_ids), ms)
    except Exception as e:
        err("loyalty", f"Не удалось получить список клиентов: {e}"); return

    if not client_ids:
        note("loyalty", "Клиентов в БД нет — пропуск"); return

    info("loyalty", f"Клиентов к обходу: {len(client_ids)}")

    LOYALTY_ENDPOINTS = [
        ("abonement",    "abonements"),
        ("certificate",  "certificates"),
        ("deposit",      "deposits"),
    ]

    rows, total_fetched, errors = [], 0, 0
    for client_id in client_ids:
        for ltype, endpoint in LOYALTY_ENDPOINTS:
            path = f"/company/{api.cid}/client/{client_id}/loyalty/{endpoint}"
            code, body, ms = api.get(path)
            if code == 404:
                continue   # у клиента нет данного типа лояльности — ожидаемо
            if code != 200:
                errors += 1
                if errors <= 5:
                    warn("loyalty", f"client {client_id} / {endpoint}: HTTP {code}")
                continue

            items = safe_data(body)
            total_fetched += len(items)
            for d in items:
                lid = safe_int(d.get("id"))
                if not lid: continue
                rows.append(_loyalty_row(cpk, client_id, ltype, lid, d))

        # Пишем батчами каждые 1000 записей — не держим всё в памяти
        if len(rows) >= 1000:
            sb.upsert_batch("loyalty", "b_client_loyalty", rows,
                            on_conflict="altegio_loyalty_id,company_id,loyalty_type")
            STATS.add("b_client_loyalty", upserted=len(rows))
            rows = []

    # Остаток
    if rows:
        n = sb.upsert_batch("loyalty", "b_client_loyalty", rows,
                            on_conflict="altegio_loyalty_id,company_id,loyalty_type")
        STATS.add("b_client_loyalty", upserted=n)

    STATS.add("b_client_loyalty", fetched=total_fetched, errors=errors)
    ok("loyalty", f"Записей лояльности: {total_fetched}  (ошибок: {errors})")


def _loyalty_row(cpk: int, client_id: int, ltype: str, lid: int, d: dict) -> dict:
    """Нормализует запись абонемента/сертификата/депозита в строку b_client_loyalty."""
    # Даты могут быть в разных полях в зависимости от типа
    return {
        "altegio_loyalty_id": lid,
        "company_id":         cpk,
        "loyalty_type":       ltype,
        "altegio_client_id":  client_id,
        "title":              safe_str(d.get("title") or d.get("name") or d.get("type_title"), 255),
        "number":             safe_str(d.get("number") or d.get("code"), 100),
        "status":             safe_str(d.get("status"), 50),
        "created_date":       parse_date(d.get("create_date") or d.get("created_at")),
        "start_date":         parse_date(d.get("start_date") or d.get("date_from") or d.get("activateDate")),
        "end_date":           parse_date(d.get("end_date")   or d.get("date_to")   or d.get("expireDate")),
        "balance":            safe_float(d.get("balance")    or d.get("amount")    or d.get("rest")),
        "visits_total":       safe_int(d.get("visits_total") or d.get("count")),
        "visits_used":        safe_int(d.get("visits_used")  or d.get("used")),
        "visits_left":        safe_int(d.get("visits_left")  or d.get("rest")
                                       or ((d.get("count") or 0) - (d.get("used") or 0))
                                       if d.get("count") else None),
        "amount":             safe_float(d.get("cost") or d.get("price") or d.get("sum")),
        "raw_data":           d,
        "synced_at":          now_iso(),
        "updated_at":         now_iso(),
    }


# =============================================================================
# PHASE 8: ACCOUNTS (кассы и счета)
# GET /accounts/{api.cid}
# Корректный endpoint. Прежние ошибочные пути (/finances/cash/, /finances/)
# возвращали 404 — таких эндпоинтов не существует в Altegio v1.
# =============================================================================

def phase8_accounts(api, sb, cpk):
    log_phase(8, "Кассы/счета → b_account  [GET /accounts/{id}]")
    code, body, ms = api.get(f"/accounts/{api.cid}")
    data = safe_data(body)
    api_log("accounts", f"/accounts/{api.cid}", code, len(data), ms)
    if code != 200 or not body.get("success"):
        err("accounts", f"Ошибка: HTTP {code}  body={str(body)[:200]}")
        return
    if not data:
        note("accounts", "Получен пустой список счетов")
        return
    _progress_tick(len(data))
    rows = []
    for d in data:
        aid = safe_int(d.get("id"))
        if not aid:
            continue
        rows.append({
            "altegio_account_id": aid,
            "company_id":         cpk,
            "title":              safe_str(d.get("title"), 255),
            "type":               safe_int(d.get("type"), 0),
            "comment":            safe_str(d.get("comment"), 500) or None,
            "is_active":          True,
            "raw_data":           d,
        })
    n = sb.upsert_batch("accounts", "b_account", rows, on_conflict="altegio_account_id,company_id")
    STATS.add("accounts", fetched=len(data), upserted=n)
    ok("accounts", f"b_account: {n} из {len(data)}")


# =============================================================================
# PHASE 9: TRANSACTIONS (финансовые транзакции)
# GET /transactions/{api.cid}?start_date=YYYYMMDD&end_date=YYYYMMDD&page=N&count=N
#
# ВАЖНО: даты передаются в формате YYYYMMDD (не YYYY-MM-DD).
# Прежние ошибочные пути (/finances/transactions/, /finance/transactions/,
# /loyalty/transactions/) возвращали 404 — они не существуют в Altegio v1.
#
# Дополнительно: per-client эндпоинты (только через /client/{id} или
# /company/{id}/client/{client_id}/loyalty/...) НЕ имеют bulk-версий:
#   - /loyalty/certificates/{id}      -> GET /company/{id}/client/{c}/loyalty/certificates
#   - /loyalty/abonements/{id}        -> GET /company/{id}/client/{c}/loyalty/abonements
#   - /clients/account/{id}           -> депозит внутри /client/{id}/{c}
# Эти данные попадают в b_client.raw_data при индивидуальной загрузке клиента.
# =============================================================================

def _tx_brief(ids, days=None, limit=20):
    """Номера платежей одной короткой строкой — для следа в журнале прогонов.

    Почему с потолком: след пишется уровнем note(), а все строки уровней ERR/WARN/NOTE
    собирает log_digest() в одно поле b_sync_log.error_details с обрезкой по 4000
    знаков НА ВЕСЬ ПРОГОН. Номер с днём занимает около 22 знаков вместе с разделителем,
    то есть 20 номеров — примерно 440 знаков на строку. Вывалив сотни номеров, фаза
    кассы съела бы весь лимит и вытеснила из журнала чужие строки прогона. Число
    остальных называется всегда — по нему видно, что перечень неполон.
    days — карта {номер: день}; передана, номера печатаются как <номер>@2026-08-25."""
    s = sorted(ids)
    head = ", ".join(f"{i}@{days[i]}" if days and i in days else str(i) for i in s[:limit])
    if len(s) > limit:
        head = f"{head} … и ещё {len(s) - limit}"
    return head


def _merge_tx_windows(dates, pad=1):
    """Дни кандидатов → непрерывные диапазоны запроса, по одному запросу на диапазон.

    Каждому дню полагается окно [день−pad … день+pad] (почему трое суток — в шапке
    _confirm_vanished_tx). Соседние и перекрывающиеся окна сливаются: три кандидата
    на 10, 11 и 12 число дают не [9…11], [10…12], [11…13], а один запрос [9…13].

    Признак слияния — окна КАСАЮТСЯ ИЛИ ПЕРЕСЕКАЮТСЯ (начало следующего не позже конца
    накопленного). При pad=1 это значит «дни расходятся не больше чем на двое суток».
    Дни, разошедшиеся сильнее, остаются разными запросами намеренно: слить их можно
    было бы и через дыру, но тогда диапазон рос бы за счёт дней, о которых никто
    не спрашивал, — а ширина диапазона это риск упереться в страницу ответа.

    dates — отсортированный список datetime.date. Возвращает список
    (начало, конец, [дни группы]) — границы включающие, обе (живая проба 2026-08-30,
    см. шапку _confirm_vanished_tx)."""
    out = []
    for d in dates:
        lo = d - datetime.timedelta(days=pad)
        hi = d + datetime.timedelta(days=pad)
        if out and lo <= out[-1][1]:
            prev_lo, prev_hi, group = out[-1]
            out[-1] = (prev_lo, max(prev_hi, hi), group + [d])
            continue
        out.append((lo, hi, [d]))
    return out


def _tx_split_span(lo, hi):
    """Кусок окна кассы → две половины по календарным дням (ARCH-056 FR-10).

    lo и hi — datetime.date, границы включающие, lo раньше hi. Середина — lo плюс
    половина числа дней между границами, нацело. Возвращает ((lo, середина),
    (середина+1, hi)): половины не пересекаются и не оставляют дыры, а кусок в два
    дня даёт два куска по одному дню. Опора — включающие границы окна у Altegio
    и отбор по локальному дню салона (живая проба 2026-08-30, шапка
    _confirm_vanished_tx): день принадлежит ровно одной половине."""
    mid = lo + datetime.timedelta(days=(hi - lo).days // 2)
    return (lo, mid), (mid + datetime.timedelta(days=1), hi)


def _tx_reconcile_strips(lo, hi_excl, overflow_days, pad=1):
    """Промежуток сверки без полос вокруг дней сверх страницы (ARCH-056 FR-14).

    lo — нижняя граница сверки (включающая), hi_excl — верхняя (исключающая), обе
    datetime.date. overflow_days — дни, чьи платежи не поместились в страницу и
    догружены листанием: полнота такого дня не доказана, и сверять по нему нельзя.
    Вокруг каждого вырезается полоса [день−pad … день+pad] — той же меркой, что отступ
    от краёв окна: наш tx_date — момент, а Altegio отбирает по локальному дню салона,
    и платёж дня сверх страницы может лежать у нас соседним днём.

    Возвращает список полуоткрытых промежутков (с, по) по возрастанию — в том виде,
    в каком их берёт SB.select_active_tx_ids. Пустые промежутки не возвращаются;
    полосы, съевшие всё, дают пустой список."""
    one = datetime.timedelta(days=1)
    cuts = sorted((d - pad * one, d + (pad + 1) * one) for d in set(overflow_days))
    out, cur = [], lo
    for cut_lo, cut_hi in cuts:
        if cut_hi <= cur:
            continue
        if cut_lo >= hi_excl:
            break
        if cut_lo > cur:
            out.append((cur, cut_lo))
        cur = max(cur, cut_hi)
    if cur < hi_excl:
        out.append((cur, hi_excl))
    return out


# Три исхода одного запроса кассы (ARCH-056 FR-15; план серии salon_numbers, R3-02).
_TX_ANSWERED  = "answered"    # HTTP 200, тело — словарь с истинным success
_TX_NO_ANSWER = "no_answer"   # Altegio.get исчерпал повторы: код 0, 429 либо 500 и выше
_TX_REFUSED   = "refused"     # мгновенный отказ на сам запрос: прочий код либо 200 без success


def _tx_budget_spent(budget):
    """Исчерпан ли предел времени отказов кассы салона (ARCH-056 FR-16).

    budget — счёт отказов салона, словарь {"fail_sec": секунды}: один на салон, общий
    у обхода окна и у прицельного переспроса. Спрашивается ПЕРЕД запросом — оборвать
    запрос на полпути нечем, поэтому наибольшая цена лежащего Altegio — предел плюс
    один исчерпанный запрос."""
    return budget["fail_sec"] >= TX_SALON_FAIL_BUDGET_SEC


def _tx_request(api, path, lo, hi, page, budget, counter, label):
    """Один запрос кассы: страница page куска [lo … hi] (datetime.date, включающие).

    Возвращает (исход, строки ответа, код HTTP). Исход — один из трёх выше.
    Время НЕ ответившего запроса прибавляется к счёту отказов салона. Меряется оно
    часами вокруг вызова api.get, а не возвращённым ms: при тайм-ауте Altegio.get
    отдаёт ms=0, а запрос при этом съел все свои обращения и паузы между ними.
    Время ответившего запроса и мгновенного отказа в счёт не идёт (ARCH-056 FR-16).
    counter — словарь {"requests", "failed"}: сколько запросов сделано и сколько
    из них не ответили; у обхода окна и у переспроса он свой."""
    t0 = time.monotonic()
    code, body, ms = api.get(path, {"page": page, "count": TX_PAGE_SIZE,
                                    "start_date": lo.strftime("%Y%m%d"),
                                    "end_date":   hi.strftime("%Y%m%d")})
    spent = time.monotonic() - t0
    data = safe_data(body)
    api_log("transactions", path, code, len(data), ms, label)
    counter["requests"] += 1
    if code == 200 and isinstance(body, dict) and body.get("success"):
        return _TX_ANSWERED, data, code
    if code == 0 or code == 429 or code >= 500:
        budget["fail_sec"] += spent
        counter["failed"] += 1
        return _TX_NO_ANSWER, data, code
    return _TX_REFUSED, data, code


def _tx_fetch_window(api, path, d_from, d_to, budget, progress=True):
    """Обход окна кассы [d_from … d_to] с резкой по датам (ARCH-056 FR-10 — FR-17).

    Базу не трогает и в журнал прогона сам не пишет — только строки api_log; ошибку
    и итог обхода печатает phase9_transactions по возвращённому.

    ПРАВИЛО. Запрос первой страницы на всё окно. Ответ короче страницы — окно получено
    полно одним запросом, и на этом всё (FR-11, FR-17: у салона с кассой в одну страницу
    путь прежний). Иначе кусок делится пополам по дням (_tx_split_span), и к каждой
    половине применяется то же правило — до куска в один день:
      · страница заполнена целиком, кусок длиннее дня → делится;
      · Altegio не ответил после штатных повторов, кусок длиннее дня → делится так же
        (FR-15): отказ на широком окне не значит отказа на узком;
      · страница заполнена целиком, кусок — один день → платежи дня догружаются
        листанием, как до резки грузилось всё окно, а день запоминается «днём сверх
        страницы» и из сверки исключается (FR-14). Полноты листание не доказывает:
        при нём Altegio теряет записи (живая проба 2026-08-30, шапка
        _confirm_vanished_tx), — хуже, чем до резки, оно не делает.

    ПОРЯДОК ПРИ ДЕЛЕНИИ: сперва первые страницы ОБЕИХ половин, потом каждая половина
    обрабатывается по своему ответу. Так случай «не ответили обе половины подряд»
    виден сразу, а не после обхода всей первой половины вглубь.

    ОТКАЗ ОБХОДА (FR-15, FR-16, R3-02) — complete=False, причина в fail:
      · не ответил кусок в один день;
      · не ответили обе половины подряд;
      · исчерпан предел времени отказов салона — проверяется перед каждым запросом,
        новых запросов после этого нет;
      · мгновенный отказ на сам запрос — без деления: делить незачем, узкое окно
        получит тот же отказ;
      · обрыв листания дня сверх страницы либо упор листания в MAX_PAGES.
    При отказе строки уже полученных кусков остаются в rows и записываются, сверка
    не идёт — как при обрыве выгрузки окна до резки.

    ПОВТОР отсекается по номеру платежа: куски по датам не пересекаются, но листание
    дня и сам Altegio повторить строку могут.

    Возвращает словарь:
      rows          — строки платежей всех полученных кусков, без повторов;
      seen_ids      — set их номеров;
      complete      — обход завершился без отказа;
      fail          — причина отказа строкой либо None;
      overflow_days — дни сверх страницы, отсортированный список datetime.date;
      chunks        — куски, полученные одной короткой страницей: отсортированный список
                      (начало, конец, число строк ответа); по нему фаза находит кусок,
                      на который Altegio ответил пусто (серия data_altegio, блок 3);
      requests      — сколько запросов кассы сделал обход;
      failed        — сколько из них не ответили после штатных повторов."""
    rows, seen_ids, overflow, chunks = [], set(), [], []
    counter = {"requests": 0, "failed": 0}
    state = {"fail": None}

    def span_label(lo, hi):
        return lo.isoformat() if lo >= hi else f"{lo.isoformat()}…{hi.isoformat()}"

    def ask(lo, hi, page=1):
        """Запрос страницы куска. None — предел времени отказов исчерпан, запроса не было."""
        if _tx_budget_spent(budget):
            state["fail"] = (f"исчерпан предел времени отказов кассы "
                             f"({budget['fail_sec']:.0f} из {TX_SALON_FAIL_BUDGET_SEC} с), "
                             f"кусок {span_label(lo, hi)} не запрашивался")
            return None
        outcome, data, code = _tx_request(api, path, lo, hi, page, budget, counter,
                                          f"{span_label(lo, hi)} page={page}")
        if outcome == _TX_ANSWERED:
            new_count = 0
            for d in data:
                tid = safe_int(d.get("id"))
                if tid and tid not in seen_ids:
                    seen_ids.add(tid)
                    rows.append(d)
                    new_count += 1
            if progress:
                _progress_tick(new_count)
        return outcome, len(data), code

    def page_day(day):
        """День сверх страницы: страницы 2, 3 … до короткой или пустой (FR-14)."""
        overflow.append(day)
        page = 2
        while page <= MAX_PAGES:
            got = ask(day, day, page)
            if got is None:
                return False
            outcome, n, code = got
            if outcome != _TX_ANSWERED:
                state["fail"] = (f"обрыв листания дня сверх страницы {day.isoformat()} "
                                 f"на странице {page} (HTTP {code})")
                return False
            if n < TX_PAGE_SIZE:
                return True
            page += 1
        state["fail"] = (f"листание дня сверх страницы {day.isoformat()} упёрлось "
                         f"в предел страниц MAX_PAGES={MAX_PAGES}")
        return False

    def settle(lo, hi, got):
        """Кусок по ответу на его первую страницу. True — кусок получен целиком."""
        outcome, n, code = got
        if outcome == _TX_REFUSED:
            state["fail"] = (f"Altegio отказал на запрос куска {span_label(lo, hi)} "
                             f"(HTTP {code}), деления нет")
            return False
        if outcome == _TX_NO_ANSWER:
            if lo >= hi:
                state["fail"] = (f"кусок в один день {lo.isoformat()} не ответил после "
                                 f"штатных повторов (HTTP {code})")
                return False
            return split(lo, hi)
        if n < TX_PAGE_SIZE:
            chunks.append((lo, hi, n))
            return True
        if lo >= hi:
            return page_day(lo)
        return split(lo, hi)

    def split(lo, hi):
        (a_lo, a_hi), (b_lo, b_hi) = _tx_split_span(lo, hi)
        got_a = ask(a_lo, a_hi)
        if got_a is None:
            return False
        if got_a[0] == _TX_REFUSED:
            return settle(a_lo, a_hi, got_a)
        got_b = ask(b_lo, b_hi)
        if got_b is None:
            return False
        if got_b[0] == _TX_REFUSED:
            return settle(b_lo, b_hi, got_b)
        if got_a[0] == _TX_NO_ANSWER and got_b[0] == _TX_NO_ANSWER:
            state["fail"] = (f"не ответили обе половины подряд: "
                             f"{span_label(a_lo, a_hi)} (HTTP {got_a[2]}) и "
                             f"{span_label(b_lo, b_hi)} (HTTP {got_b[2]})")
            return False
        return settle(a_lo, a_hi, got_a) and settle(b_lo, b_hi, got_b)

    first = ask(d_from, d_to)
    if first is not None:
        settle(d_from, d_to, first)

    return {
        "rows":          rows,
        "seen_ids":      seen_ids,
        "complete":      state["fail"] is None,
        "fail":          state["fail"],
        "overflow_days": sorted(overflow),
        "chunks":        sorted(chunks),
        "requests":      counter["requests"],
        "failed":        counter["failed"],
    }


def _confirm_vanished_tx(api, sb, company_id, path, vanished, budget=None, counter=None):
    """Прицельный переспрос Altegio по кандидатам на гашение.

    ЗАЧЕМ. Сверка-по-отсутствию гасит платёж по единственному основанию: «его не было
    в ответе Altegio». Но Altegio при листании молча теряет записи (живая проба
    2026-08-30) — и ровно так на боевой базе два живых платежа на 87 евро три месяца
    числились удалёнными. Первая защита — сверять только по кускам окна, пришедшим
    одной короткой страницей (_tx_fetch_window); это — вторая, независимая: прежде
    чем погасить, спросить ещё раз и прицельно.

    КАК СПРАШИВАЕМ. Ручка одной транзакции есть (/finance_transactions/{cid}/{id}, станок
    тестового салона), но форма беднее: дата без пояса, без visit_id; проба 2026-08-30 её не нашла. Спрашиваем тем же
    GET /transactions коротким окном по дням. Поэтому кандидаты группируются ПО ДНЯМ,
    а соседние дни склеиваются в один диапазон (см. ниже): запрос на диапазон
    возвращает все платежи этих дней разом, а поштучный вернул бы беднее форму.

    ЦЕНА ЗАВИСИТ ОТ ЧИСЛА ПОЛОС ДНЕЙ, а не от числа кандидатов: сколько бы платежей
    ни исчезло, первых запросов будет столько, сколько непрерывных полос дают дни
    кандидатов после склейки (см. ниже). Сверх того запросы добавляет только деление
    полосы, не поместившейся в страницу (см. «ПОЛНАЯ СТРАНИЦА ОТВЕТА»), — оно идёт
    до одного дня. Сколько запросов вышло на деле, phase9_transactions печатает
    строкой после переспроса. На салоне без исчезнувших запросов ноль — сюда вообще
    не заходим.

    ОКНО ПЕРЕСПРОСА — ТРОЕ СУТОК ВОКРУГ ДНЯ, А НЕ ОДИН ДЕНЬ. Altegio фильтрует окно по
    ЛОКАЛЬНОМУ дню салона, а наш tx_date — момент времени (timestamptz, читается в UTC).
    На стыке суток день и момент расходятся: платёж, сделанный в салоне поздно вечером
    или ранним утром, у нас лежит соседним днём. Спроси мы ровно один день — Altegio
    честно ответил бы «такого платежа в этом дне нет», и живой платёж был бы погашен
    С ПОДТВЕРЖДЕНИЕМ, то есть защита сработала бы наоборот. Отступ в сутки с каждого
    края закрывает расхождение при любой таймзоне мира — той же меркой, что и буфер
    границ окна сверки в phase9_transactions.

    ОБЕ ГРАНИЦЫ ОКНА У ALTEGIO ВКЛЮЧАЮЩИЕ — и start_date, и end_date приходят в ответе
    сами (живая проба 2026-08-30, один из наших салонов, GET /transactions):
      [20260825 … 20260825] → 17 записей, все за 2026-08-25;
      [20260825 … 20260826] → 29 записей, дни 25 и 26;
      [20260824 … 20260826] → 38 записей, дни 24, 25 и 26.
    На этом замере стоит выбор отступа, и без него он не проверяем. При включающих
    границах окно [день−1 … день+1] покрывает все три возможных локальных дня платежа
    {U−1, U, U+1} — этого достаточно. Будь верхняя граница исключающей, окно накрывало
    бы только {U−1, U}, и платёж с локальным днём U+1 гасился бы «с подтверждением» —
    защита сработала бы наоборот, ровно в том углу, ради которого отступ и заведён.

    ОКНА СОСЕДНИХ ДНЕЙ СКЛЕИВАЮТСЯ В ОДИН ЗАПРОС. Кандидаты на 10, 11 и 12 число дали
    бы три почти одинаковых запроса — [9…11], [10…12], [11…13], — тогда как один
    запрос [9…13] отвечает на все три. Поэтому дни кандидатов сливаются в непрерывные
    диапазоны (_merge_tx_windows) и запрос идёт на диапазон; принадлежность номера
    по-прежнему проверяется ПО СОСТАВУ ОТВЕТА, а не по запрошенным границам.
    ЗАЧЕМ ЭКОНОМИЯ: прогон идёт по ВСЕМ салонам в одном процессе под общим бюджетом
    времени (пределы — timeout-minutes в .github/workflows/b_fast_sync.yml и
    b_nightly.yml), потолка на сам прогон нет. Сбой
    у Altegio, задевший много салонов разом — ровно тот сценарий, из которого выросла
    серия, — набирает у каждого салона неделю придержанных дней, и при 100 салонах
    бюджет быстрого прогона пробивается. Отказ при этом тихий: прогон убивает таймаут,
    и салоны в хвосте списка не синхронизируются вовсе.
    Склейка не выводит за окно фазы: полоса переспроса целиком лежит внутри уже
    выгруженного окна (кандидаты берутся из [tx_from+1 … DATE_TO), а выгрузка шла по
    [tx_from … DATE_TO]). От полной страницы это не страхует — у крупной кассы
    склеенная полоса в страницу может не поместиться, и тогда она делится (ниже).

    ТРИ ИСХОДА НА ПОЛОСУ (решение владельца 3.1 от 2026-08-30; единица — полоса
    дней, но исходы 1 и 2 решаются по каждому номеру отдельно):
      1. номер пришёл в ответе        → платёж ЖИВОЙ, из списка на гашение убираем;
      2. номера нет, ответ штатный    → гашение ПОДТВЕРЖДЕНО;
      3. ответ не получен или не
         доказывает полноту диапазона → диапазон ПРИДЕРЖИВАЕТСЯ целиком, не гасим
                                        никого, платежи ждут следующего прогона.
    Довод: ошибиться можно в две стороны, и они несимметричны. Лишний живой платёж
    завышает выручку и виден при первой же сверке. Ложно погашенный занижает её молча —
    именно так 87 евро пропали на три месяца незамеченными. Из двух ошибок выбираем
    заметную.

    ПОЛНАЯ СТРАНИЦА ОТВЕТА — ПОЛОСА ДЕЛИТСЯ (ARCH-056 FR-13). Признак «страница
    короче запрошенной» — здесь единственный признак того, что кусок пришёл целиком:
    meta у GET /transactions пустой (живая проба 2026-08-30), обещанного итога нет.
    Ответ в страницу и больше значит, что кусок мог прийти обрезанным, — а это ровно
    то место, где Altegio теряет записи; доказать отсутствие таким ответом нельзя.
    Поэтому полоса режется пополам по дням тем же правилом, что окно фазы
    (_tx_split_span), до кусков, пришедших короткой страницей. Состав ответа полосы —
    объединение ответов её кусков, и полоса даёт исходы 1 и 2 только когда полно
    получены ВСЕ её куски. День, который и один пришёл полной страницей, — исход 3
    для всей полосы: это день сверх страницы, появившийся между обходом окна
    и переспросом, листанием его здесь не добирают.
    ПОЧЕМУ БЕЗ ДЕЛЕНИЯ НЕЛЬЗЯ: сверка идёт и у кассы, чьё окно в страницу не
    поместилось, и склеенная полоса дней у такой кассы даёт полную страницу. Переспрос
    придерживал бы гашение при каждом прогоне, и сверка у крупной кассы не шла бы.

    КУСОК, НА КОТОРЫЙ ALTEGIO НЕ ОТВЕТИЛ ИЛИ ОТКАЗАЛ, — ИСХОД 3 БЕЗ ДЕЛЕНИЯ. В отличие
    от обхода окна, переспросу пробовать узкое окно незачем: придержанный платёж
    остаётся живым и ждёт следующего прогона, это безопасная сторона.

    ПРЕДЕЛ ВРЕМЕНИ ОТКАЗОВ — ОБЩИЙ С ОБХОДОМ ОКНА (ARCH-056 FR-16). Время запроса,
    не ответившего после штатных повторов, идёт в тот же счёт отказов салона (budget),
    что и у _tx_fetch_window. Счёт исчерпан — эта полоса и все остальные
    придерживаются БЕЗ запроса: иначе у салона с неделей придержанных дней лежащий
    Altegio стоил бы по исчерпанному запросу на каждую полосу.

    Записи, вернувшейся с пометкой «удалена», исход 1 не различает намеренно: любое
    появление номера в ответе оставляет платёж живым, а пометку удаления поставит
    обычный upsert, когда запись придёт в общем окне выгрузки, — там она читается из
    поля deleted самой Altegio, а не выводится из отсутствия.

    Запросы идут через тот же объект api — у него уже есть пауза между запросами,
    повторы и разбор 429; своего HTTP здесь не заводится.

    budget  — счёт отказов салона, тот же словарь, что у обхода окна; не передан —
              заводится свой, с нуля.
    counter — словарь {"requests", "failed"}: сюда считаются запросы переспроса;
              не передан — счёт ведётся и теряется.

    Возвращает (confirmed, alive, held):
      confirmed — {номер: день} подтверждённых к гашению;
      alive     — set номеров, снятых с гашения переспросом;
      held      — список (дни, причина, set номеров) — что не гасили и почему.
                  Все причины здесь — техническая поломка либо недоказанная
                  полнота ответа, поэтому в журнал прогона они идут уровнем warn(),
                  а не note() (разбор — в phase9_transactions на месте вывода).
                  Штатные исходы переспроса — это alive и confirmed, они не held."""
    confirmed, alive, held = {}, set(), []
    if budget is None:
        budget = {"fail_sec": 0.0}
    if counter is None:
        counter = {"requests": 0, "failed": 0}

    days = sb.select_tx_days(company_id, vanished)
    dateless = {tid for tid in vanished if tid not in days}
    if dateless:
        # День не прочитался — спросить не о чем, а гасить без переспроса нельзя.
        held.append(("день неизвестен", "дата платежа не прочиталась из базы", dateless))

    by_day = {}
    for tid, day in days.items():
        by_day.setdefault(day, set()).add(tid)

    # Дни, чью дату удалось разобрать, идут в склейку; неразобранные придерживаются
    # сразу — окна для них не построить.
    parsed = {}
    for day in sorted(by_day):
        try:
            parsed[datetime.date.fromisoformat(day)] = day
        except ValueError:
            held.append((day, "день платежа не разобрался", by_day[day]))

    for lo_d, hi_d, group in _merge_tx_windows(sorted(parsed)):
        ids = set()
        for d in group:
            ids |= by_day[parsed[d]]
        # Подпись группы для журнала: до трёх дней — перечислением, дальше «первый…
        # последний (N дней)». Тем же доводом, что и потолок в _tx_brief: строка идёт
        # в b_sync_log.error_details, где на весь прогон 4000 знаков, а сплошная полоса
        # кандидатов дала бы здесь список на несколько сотен знаков.
        span = (", ".join(parsed[d] for d in group) if len(group) <= 3
                else f"{parsed[group[0]]}…{parsed[group[-1]]} ({len(group)} дн.)")
        # Полоса спрашивается кусками: сперва целиком, а кусок, пришедший полной
        # страницей, делится пополам до одного дня (ARCH-056 FR-13). seen — объединение
        # ответов кусков; reason — почему полоса придержана, None — получена полно вся.
        seen, reason = set(), None
        pieces = [(lo_d, hi_d)]
        while pieces:
            p_lo, p_hi = pieces.pop()
            if _tx_budget_spent(budget):
                reason = (f"исчерпан предел времени отказов кассы "
                          f"({budget['fail_sec']:.0f} из {TX_SALON_FAIL_BUDGET_SEC} с) — "
                          f"запрос не делался")
                break
            outcome, data, code = _tx_request(
                api, path, p_lo, p_hi, 1, budget, counter,
                f"confirm {span} ({p_lo.strftime('%Y%m%d')}…{p_hi.strftime('%Y%m%d')})")
            # Два разных отказа, и путать их нельзя: сети/сервера не было вовсе — или ответ
            # пришёл, но Altegio в нём отказал. Исход один (придерживаем), а чинится разное.
            if outcome != _TX_ANSWERED and code != 200:
                reason = f"ответ не получен (HTTP {code})"
                break
            if outcome != _TX_ANSWERED:
                reason = "ответ получен, но Altegio отказал (HTTP 200, success=false)"
                break
            if len(data) >= TX_PAGE_SIZE:
                if p_lo >= p_hi:
                    reason = (f"ответ пришёл полной страницей ({len(data)} из "
                              f"{TX_PAGE_SIZE}) за один день {p_lo.isoformat()} — "
                              f"часть дня могла не прийти")
                    break
                first_half, second_half = _tx_split_span(p_lo, p_hi)
                pieces.append(second_half)
                pieces.append(first_half)
                continue
            seen |= {safe_int(rec.get("id")) for rec in data}
        if reason is not None:
            held.append((span, reason, ids))
            continue
        for d in group:
            day = parsed[d]
            for tid in by_day[day]:
                if tid in seen:
                    alive.add(tid)
                else:
                    confirmed[tid] = day

    return confirmed, alive, held


# -----------------------------------------------------------------------------
# ОБХОД КУСКАМИ — НЕ ОДИН СНИМОК КАССЫ (серия data_altegio, блок 3; карточка 4PX)
# -----------------------------------------------------------------------------
# Окно, не поместившееся в страницу, обход спрашивает кусками несколькими запросами подряд,
# и ответ перестаёт быть одним снимком кассы. Отсюда два случая, в которых живой платёж
# гасился бы до следующей выгрузки:
#   1. Пустой ответ на кусок. Altegio ответил на кусок успехом без строк, а у нас в днях
#      куска лежат платежи: пустой ответ неотличим от дней без платежей, и все наши платежи
#      этих дней стали бы кандидатами, между которыми и гашением один переспрос. Защита —
#      _tx_recheck_empty_chunks: такой кусок переспрашивается один раз; остался пустым —
#      его кандидаты не гасятся (придержаны, предупреждение в журнал прохода).
#   2. Смена даты во время обхода. Платёж, которому в Altegio сменили дату из куска, ещё
#      не запрошенного, в кусок, уже запрошенный, не попал ни в один ответ, а переспрос
#      вокруг прежнего дня подтвердил бы его отсутствие. Защита — _tx_rewalk_confirmed:
#      подтверждённые к гашению ищутся ещё раз по всему окну обхода, вторым обходом.
# Обе защиты работают только при обходе больше чем одним запросом: окно в одну страницу —
# один снимок, путь прежний. Переоформленный платёж (Altegio убрал старый номер) отсутствует
# во всех ответах и гасится, как прежде, — двойного счёта выручки нет.

def _tx_recheck_empty_chunks(api, sb, company_id, path, walk, vanished, budget, counter, pad=1):
    """Кандидаты на гашение из кусков, на которые Altegio ответил пусто (случай 1 выше).

    Кусок обхода, пришедший пустой короткой страницей, «содержит» кандидата, если день
    кандидата лежит в [начало−pad … конец+pad]: наш tx_date — момент, а Altegio отбирает по
    локальному дню салона, и живой платёж раннего утра у нас лежит соседним днём (тот же
    отступ, что у краёв окна сверки). Цена отступа названа: платёж, правда удалённый в день
    рядом с куском без платежей (салон закрыт), тоже придерживается — с предупреждением
    каждый прогон, пока окно не сдвинется. Выбор по решению владельца 3.1 от 2026-08-30 (шапка
    _confirm_vanished_tx): из двух ошибок — заметная. Такой кусок переспрашивается один раз,
    первой страницей, тем же запросом:
      · пришёл непустой короткой страницей — номера ответа живые, прочие кандидаты куска
        идут к обычному переспросу;
      · снова пустой — кандидаты куска придерживаются: «пустой ответ на кусок с нашими
        платежами» — не доказательство их удаления;
      · пришёл полной страницей, не ответил, отказал, исчерпан предел — придерживаются.
    Счёт отказов — общий с обходом и переспросом (budget, ARCH-056 FR-16).

    Возвращает (remaining, alive, held): remaining — кандидаты, идущие дальше к переспросу;
    alive — номера, найденные повторным ответом; held — список (дни, причина, set номеров)
    той же формы, что у _confirm_vanished_tx."""
    remaining, alive, held = set(vanished), set(), []
    if walk.get("requests", 0) <= 1:
        return remaining, alive, held
    empty = [(lo, hi) for lo, hi, n in walk.get("chunks", []) if n == 0]
    if not empty or not remaining:
        return remaining, alive, held
    days = sb.select_tx_days(company_id, remaining)
    parsed = {}
    for tid, day in days.items():
        try:
            parsed[tid] = datetime.date.fromisoformat(str(day)[:10])
        except ValueError:
            continue
    one = datetime.timedelta(days=pad)
    for lo, hi in empty:
        ids = {tid for tid, d in parsed.items()
               if tid in remaining and lo - one <= d <= hi + one}
        if not ids:
            continue
        span = lo.isoformat() if lo >= hi else f"{lo.isoformat()}…{hi.isoformat()}"
        if _tx_budget_spent(budget):
            reason = (f"кусок ответил пусто, а переспросить нельзя — исчерпан предел времени "
                      f"отказов кассы ({budget['fail_sec']:.0f} из {TX_SALON_FAIL_BUDGET_SEC} с)")
        else:
            outcome, data, code = _tx_request(api, path, lo, hi, 1, budget, counter,
                                              f"empty-recheck {span}")
            if outcome == _TX_NO_ANSWER:
                reason = f"кусок ответил пусто, переспрос не получил ответа (HTTP {code})"
            elif outcome != _TX_ANSWERED:
                reason = (f"кусок ответил пусто, на переспрос Altegio отказал (HTTP {code}"
                          f"{', success=false' if code == 200 else ''})")
            elif not data:
                reason = ("кусок ответил пусто и на переспрос — у нас в днях куска и соседних "
                          "платежи есть")
            elif len(data) >= TX_PAGE_SIZE:
                reason = (f"кусок ответил пусто, а переспрос — полной страницей ({len(data)} "
                          f"из {TX_PAGE_SIZE}), полноту доказать нечем")
            else:
                got = {safe_int(rec.get("id")) for rec in data}
                found = ids & got
                alive |= found
                remaining -= found
                continue
        held.append((span, reason, ids))
        remaining -= ids
    return remaining, alive, held


def _tx_rewalk_confirmed(api, path, d_from, d_to, confirmed, walk, budget, counter):
    """Подтверждённые к гашению ищутся ещё раз по всему окну обхода (случай 2 выше).

    Зовётся после _confirm_vanished_tx и только при обходе больше чем одним запросом и
    непустом confirmed. Второй обход — тот же _tx_fetch_window по [d_from … d_to] с общим
    счётом отказов: платёж, переехавший во время первого обхода в уже запрошенный кусок,
    во втором лежит там, где его спросят. Найденный — живой. Второй обход завершился
    отказом — придерживаются все подтверждённые: доказать их отсутствие нечем.
    counter — {"requests", "failed"}: сюда прибавляются запросы второго обхода.

    Возвращает (confirmed, alive, held) — confirmed без найденных, held той же формы,
    что у _confirm_vanished_tx."""
    if walk.get("requests", 0) <= 1 or not confirmed:
        return dict(confirmed), set(), []
    # Отметку хода группы (_progress_tick) второй обход не ведёт: он ничего не записывает,
    # а число группы видит интерфейс — строки окна посчитались бы дважды.
    second = _tx_fetch_window(api, path, d_from, d_to, budget, progress=False)
    counter["requests"] += second["requests"]
    counter["failed"] += second["failed"]
    if not second["complete"]:
        span = f"{d_from.isoformat()}…{d_to.isoformat()}"
        return {}, set(), [(span, f"второй обход окна завершился отказом: {second['fail']}",
                            set(confirmed))]
    alive = {tid for tid in confirmed if tid in second["seen_ids"]}
    return {tid: day for tid, day in confirmed.items() if tid not in alive}, alive, []


def phase9_transactions(api, sb, cpk):
    # Расширяем окно для транзакций: они могут создаваться в Altegio задним числом
    # (администратор закрывает визит/кассу позже), стандартное 2-дневное окно их теряет
    tx_from = DATE_FROM
    if TX_LOOKBACK_DAYS > 0:
        today = datetime.date.today()
        lookback_date = (today - datetime.timedelta(days=TX_LOOKBACK_DAYS)).strftime("%Y-%m-%d")
        if lookback_date < DATE_FROM:
            tx_from = lookback_date
    log_phase(9, f"Транзакции → b_transaction  [GET /transactions/{'{id}'}  {tx_from}…{DATE_TO}]")

    path = f"/transactions/{api.cid}"

    # ОБХОД ОКНА — _tx_fetch_window: один запрос, если окно умещается в страницу,
    # иначе резка по датам до дня (ARCH-056 FR-10 — FR-17); даты в запрос уходят
    # в формате YYYYMMDD, его ставит _tx_request. Устройство и отказы — в шапке
    # обхода, второго изложения здесь нет намеренно.
    # tx_budget — счёт отказов кассы ЭТОГО салона: один на обход окна и на прицельный
    # переспрос ниже (FR-16).
    # fetch_complete — обход завершился без отказа: каждый кусок окна получен целиком.
    # Сверка-по-отсутствию (ниже) выполняется ТОЛЬКО при fetch_complete: иначе
    # оборванная выгрузка приняла бы недополученные транзакции за «исчезнувшие».
    # overflow_days — дни, которые и одни не поместились в страницу: их платежи
    # догружены листанием, полнота не доказана, в сверке они не участвуют (FR-14).
    tx_budget = {"fail_sec": 0.0}
    walk = _tx_fetch_window(api, path,
                            datetime.date.fromisoformat(tx_from),
                            datetime.date.fromisoformat(DATE_TO), tx_budget)
    all_data, seen_ids = walk["rows"], walk["seen_ids"]
    fetch_complete = walk["complete"]
    overflow_days = walk["overflow_days"]
    if not fetch_complete:
        err("transactions",
            f"Ошибка выгрузки окна кассы {tx_from}…{DATE_TO}: {walk['fail']}")
    # Число запросов — для замера цены резки на живой кассе (ARCH-056 NFR-1).
    info("transactions",
         f"обход окна: запросов кассы {walk['requests']}, из них не ответили "
         f"{walk['failed']}, дней сверх страницы {len(overflow_days)} "
         f"(страница {TX_PAGE_SIZE}, окно {tx_from}…{DATE_TO})")

    info("transactions", f"Получено уникальных транзакций: {len(all_data)}")
    if not all_data:
        note("transactions", "Транзакций в периоде нет")
        STATS.add("transactions", fetched=0, upserted=0)
        return

    # ПРИМЕЧАНИЕ: инкрементальный фильтр по last_change_date здесь НЕ применяется.
    # Транзакции создаются один раз и не изменяются — их last_change_date
    # всегда старее _LAST_SYNC_AT, что приводит к пропуску всех записей.
    # Инкрементальность обеспечивается через параметры start_date/end_date в API.
    #
    # ВРЕМЯ ОПЕРАЦИИ (ARCH-048 FR-19, FR-25; блок 2.3 серии webhook_kinds). В одном поле
    # date Altegio шлёт два разных времени: у операции, привязанной к визиту
    # (record_id или visit_id больше нуля), — время визита по часам салона с чужим
    # поясом; у операции без визита — настоящий момент с тем же поясом. Первое
    # читается без пояса строки, в поясе салона (parse_dt_salon_local), второе —
    # как прежде, с поясом строки. last_change_date — всегда с поясом, как прежде.
    # Пояс салона берётся чтением карточки компании (b_company).
    # Прочитать его не удалось — привязанные
    # операции пишутся прежним способом, и это видно замечанием в журнале прогона.
    # Операции старше окна фазы не переписываются (решение «Старые платежи» 72):
    # фаза пишет только то, что вернул Altegio за окно выгрузки.
    company_row = sb.select_one("b_company", "company_id", cpk)
    salon_tz = _validate_timezone((company_row or {}).get("timezone"))
    tz_fallback = 0
    rows = []
    for d in all_data:
        tid = safe_int(d.get("id"))
        if not tid:
            continue
        linked_to_visit = ((safe_int(d.get("record_id"), 0) or 0) > 0
                           or (safe_int(d.get("visit_id"), 0) or 0) > 0)
        tx_date = None
        raw_date = str(d.get("date") or "").strip()
        if linked_to_visit and raw_date and not raw_date.isdigit():
            tx_date = parse_dt_salon_local(raw_date, salon_tz)
            if tx_date is None:
                tz_fallback += 1
        if tx_date is None:
            tx_date = parse_dt(d.get("date"))
        exp  = d.get("expense")  or {}
        acc  = d.get("account")  or {}
        cli  = d.get("client")   or {}
        mst  = d.get("master")   or {}
        sup  = d.get("supplier") or {}
        rows.append({
            "altegio_tx_id":       tid,
            "company_id":          cpk,
            "document_id":         safe_int(d.get("document_id")),
            "altegio_record_id":   safe_int(d.get("record_id")),
            "altegio_visit_id":    safe_int(d.get("visit_id")),
            "tx_date":             tx_date,
            "amount":              safe_float(d.get("amount"), 0.0),
            "comment":             safe_str(d.get("comment"), 1000) or None,
            "expense_id":          safe_int(exp.get("id")),
            "expense_title":       safe_str(exp.get("title"), 255),
            "altegio_account_id":  safe_int(acc.get("id")),
            "account_title":       safe_str(acc.get("title"), 255),
            "altegio_client_id":   safe_int(cli.get("id")),
            "client_name":         safe_str(cli.get("name"), 255),
            "client_phone":        safe_str(cli.get("phone"), 30),
            "altegio_master_id":   safe_int(mst.get("id")),
            # Altegio несёт имя мастера в "name" (форма списка, живой прогон 2026-09-19); "title" — запасной.
            "master_name":         safe_str(mst.get("name"), 255) or safe_str(mst.get("title"), 255),
            "altegio_supplier_id": safe_int(sup.get("id")),
            "supplier_title":      safe_str(sup.get("title"), 255),
            "sold_item_id":        safe_int(d.get("sold_item_id")),
            "sold_item_type":      safe_str(d.get("sold_item_type"), 50),
            "is_deleted":          bool(d.get("deleted", False)),
            "last_change_date":    parse_dt(d.get("last_change_date")),
            "raw_data":            d,
            "synced_at":           now_iso(),
        })

    if tz_fallback:
        warn("transactions",
             f"время операций визита: пояс салона не прочитан "
             f"(b_company.timezone={((company_row or {}).get('timezone'))!r}) либо дата "
             f"не разобралась — {tz_fallback} операций записаны с поясом строки Altegio, "
             f"как до починки (company={cpk})")

    n = sb.upsert_batch("transactions", "b_transaction", rows, on_conflict="altegio_tx_id,company_id")
    STATS.add("transactions", fetched=len(all_data), upserted=n)
    ok("transactions", f"b_transaction: {n} из {len(all_data)}")

    # -------------------------------------------------------------------------
    # СВЕРКА-ПО-ОТСУТСТВИЮ — гасим «тихие» удаления Altegio (переоформленные платежи).
    # При переносе платежа между счетами / сторно старая транзакция исчезает из
    # ответа GET /transactions, но у нас остаётся is_deleted=false → двойной счёт
    # выручки. Помечаем такие как is_deleted=true — но НЕ по одному лишь отсутствию
    # в ответе окна: каждый кандидат сперва переспрашивается прицельно, см. ниже.
    #
    # ПОДТВЕРЖДАЮЩИЙ ПЕРЕСПРОС — вторая, независимая защита (блок 2 серии
    # revenue_cash_reconcile). Отсутствие в ответе окна — не приговор: Altegio при
    # листании молча теряет записи, и на боевой базе два живых платежа на 87 евро так
    # три месяца числились удалёнными. Прежде чем гасить, спрашиваем ещё раз, окном
    # вокруг дня кандидата, и гасим только подтверждённое; ответ не получен — не гасим
    # никого за этот день. Устройство, окно и три исхода — в _confirm_vanished_tx,
    # второго изложения здесь нет намеренно.
    #
    # СЛЕД ГАШЕНИЙ поимённый и уровнем note() — попадает в журнал прогонов
    # (b_sync_log.error_details), а не только в консоль: через месяц по нему видно,
    # куда делся конкретный платёж. След переживает и падение прогона в любой фазе
    # ПОСЛЕ этой: раньше исключение уводило в sync_log_error, и тот писал в то же поле
    # одну траекторию, затирая накопленное, — теперь траектория дописывается К журналу
    # (см. _crash_details). Без этого гашения оставались бы в базе без объяснения —
    # ровно тот пробел, ради которого фаза и переделывалась.
    #
    # ГРАНИЦЫ БЕЗ ТАЙМЗОНЫ. Altegio фильтрует окно по локальному дню салона, а
    # наш tx_date — это момент времени (timestamptz, сравнивается в UTC). На стыке
    # суток день и момент расходятся → транзакция у края окна могла бы ложно попасть
    # в «исчезнувшие». Решение: окно сверки сужаем на одни сутки внутрь с каждого
    # края (tx_from+1 … DATE_TO-1). Расхождение «дата vs момент» при любой таймзоне
    # мира не превышает суток, поэтому отступ в день гарантирует: все наши кандидаты
    # лежат в локальном дне-диапазоне, который Altegio точно вернул → ноль ложных
    # гашений, без единой строки tz-арифметики. Граничный день добирается следующими
    # прогонами (окно скользящее, запуск 5×/день) — самозалечивание уже в дизайне.
    #
    # ПРОЧИЕ ГАРДЫ: только при обходе окна без отказа (fetch_complete), только по
    # дням, чей кусок окна пришёл одной короткой страницей (полосы ниже), и при
    # непустом результате (all_data — иначе ранний return выше). Направление diff —
    # IN(vanished) (горстка), а не NOT IN(seen_ids) (тысячи id → длина URL).
    # Обратимо: вернувшаяся транзакция снимает флаг через upsert при след. синхр.
    #
    # ПОЧЕМУ ДЕНЬ СВЕРХ СТРАНИЦЫ НЕ СВЕРЯЕТСЯ. Полноту выгрузки транзакций доказать
    # нечем: meta у GET /transactions приходит пустым (проверено живой пробой
    # 2026-08-30), то есть обещанного итога, с которым сверяются справочники, здесь
    # нет вовсе. Единственный признак полноты — ответ одной страницей и короче
    # страницы (ARCH-056 FR-11); при листании Altegio записи теряет. Окно, не
    # поместившееся в страницу, обход режет до кусков, у которых этот признак есть,
    # — по ним сверка и идёт, сколько бы их ни было (FR-12). День, который и один
    # не поместился, получен листанием: полноту не доказали — по нему никого не гасим.
    # Исключается он вместе с соседними днями на ширину того же отступа, что у краёв
    # окна (_tx_reconcile_strips, FR-14).
    # -------------------------------------------------------------------------
    if fetch_complete:
        if overflow_days:
            # Уровень warn(), а не info(): в журнал прогона (b_sync_log.error_details)
            # попадают строки уровней ERR, WARN и NOTE — их собирает log_digest() при
            # ЛЮБОМ исходе прогона, — а info() и строки api_log видны только в консоли
            # прогона, и день без сверки остался бы незамеченным. Усиливать до err()
            # нельзя: err() поднимает _ERRORS, статус прогона становится failed,
            # а финализация подключения салона ищет только успешные прогоны
            # (см. sync_log_finish) — день сверх страницы заблокировал бы онбординг.
            # Дат в строке не больше пяти — тот же довод, что у потолка в _tx_brief.
            shown = ", ".join(d.isoformat() for d in overflow_days[:5])
            more = (f" … и ещё {len(overflow_days) - 5}"
                    if len(overflow_days) > 5 else "")
            warn("transactions",
                 f"reconcile: дни сверх страницы исключены из сверки вместе с соседними "
                 f"— платежи дня не поместились в страницу {TX_PAGE_SIZE} и догружены "
                 f"листанием, полноту доказать нечем (meta у /transactions пустой): "
                 f"{shown}{more}")
        # Буфер: нижняя граница +1 день, верхняя = DATE_TO (исключающая → последний
        # проверяемый день DATE_TO-1). seen_ids остаётся за полное запрошенное окно.
        date_lo = (datetime.date.fromisoformat(tx_from)
                   + datetime.timedelta(days=1)).strftime("%Y-%m-%d")
        date_hi = DATE_TO  # исключающая верхняя граница (lt)
        if date_lo >= date_hi:
            info("transactions",
                 f"reconcile: пропущен — окно уже двух суток ({tx_from}…{DATE_TO}), "
                 "буфер схлопнулся, сверка по границам небезопасна")
        else:
            # Кандидаты берутся по полосам: промежуток сверки без дней сверх страницы
            # и их соседей. Без таких дней полоса одна — весь промежуток.
            strips = _tx_reconcile_strips(datetime.date.fromisoformat(date_lo),
                                          datetime.date.fromisoformat(date_hi),
                                          overflow_days)
            our_ids = set()
            for strip_lo, strip_hi in strips:
                our_ids |= sb.select_active_tx_ids(cpk, strip_lo.isoformat(),
                                                   strip_hi.isoformat())
            vanished = our_ids - seen_ids
            if not vanished:
                STATS.add("tx_reconcile", fetched=len(our_ids), upserted=0)
                ok("transactions",
                   f"reconcile: исчезнувших нет (проверено {len(our_ids)}, company={cpk})")
            else:
                # Отсутствие в ответе окна — ещё не приговор: спрашиваем прицельно по
                # дням кандидатов, склеенным в непрерывные диапазоны (устройство — в
                # шапке _confirm_vanished_tx). Переспрос — чтение, поэтому идёт и в DRY_RUN;
                # запись по-прежнему не делается (её держит сам soft_delete_tx).
                # Счёт отказов салона у переспроса тот же, что у обхода окна (FR-16).
                confirm_counter = {"requests": 0, "failed": 0}
                # Обход кусками — не один снимок (серия data_altegio, блок 3): кандидаты из
                # куска, ответившего пусто, сперва переспрашиваются кусками; подтверждённые
                # переспросом ищутся вторым обходом окна. Устройство — в шапке раздела
                # «ОБХОД КУСКАМИ» выше; у окна в одну страницу обе защиты молчат.
                to_confirm, alive_empty, held_empty = _tx_recheck_empty_chunks(
                    api, sb, cpk, path, walk, vanished, tx_budget, confirm_counter)
                confirmed, alive, held = _confirm_vanished_tx(
                    api, sb, cpk, path, to_confirm,
                    budget=tx_budget, counter=confirm_counter) if to_confirm else ({}, set(), [])
                confirmed, alive_rewalk, held_rewalk = _tx_rewalk_confirmed(
                    api, path, datetime.date.fromisoformat(tx_from),
                    datetime.date.fromisoformat(DATE_TO), confirmed, walk,
                    tx_budget, confirm_counter)
                alive = alive | alive_empty | alive_rewalk
                held = held_empty + held + held_rewalk
                info("transactions",
                     f"переспрос: запросов кассы {confirm_counter['requests']}, из них "
                     f"не ответили {confirm_counter['failed']} (кандидатов {len(vanished)}; "
                     f"живыми после пустого куска {len(alive_empty)}, после второго обхода "
                     f"{len(alive_rewalk)})")

                # СЛЕД ГАШЕНИЙ — поимённый, уровнем note() (решение владельца 1.2 от
                # 2026-08-30). Уровень выбран не для красоты: в журнал прогонов
                # (b_sync_log.error_details) попадают строки ERR, WARN и NOTE — их
                # собирает log_digest(), — а info() и api_log видны только в консоли
                # прогона и через месяц не отвечают на вопрос «куда делся этот платёж».
                # Именно поэтому разбор 30 августа потребовал сплошной сверки 1330
                # записей руками. Уровень warn() здесь не годится: он поднимает счётчик
                # замечаний и зажигает у салона «загрузка с оговорками» на штатной
                # работе сверки.
                if alive:
                    note("transactions",
                         f"reconcile: переспрос вернул живыми {len(alive)} из "
                         f"{len(vanished)} — гашение снято: {_tx_brief(alive)}")
                # ПРИДЕРЖАННЫЕ — уровнем warn(), а не note(), и разница не косметическая.
                # Все причины held — техническая поломка: ответа не было, Altegio отказал,
                # день не прочитался из базы, день не разобрался, полнота ответа не
                # доказана, исчерпан предел времени отказов кассы. Такое держится прогон
                # за прогоном и само не проходит: платежи висят непроверенными, пока
                # причину не устранят. note() этого не показал
                # бы никак — он намеренно не поднимает счётчик замечаний, то есть салон
                # не получает «загрузку с оговорками», и молчаливый простой сверки виден
                # только тому, кто откроет журнал и дочитает до конца. Тот же выбор и по
                # тому же доводу сделан для дня сверх страницы, исключённого из сверки
                # (warn выше по этой же фазе). Штатные исходы переспроса — «вернул живыми»
                # и «погашено» — остаются note(): это работа, а не поломка.
                if held:
                    parts = [f"{day} — {reason}, платежей {len(ids)} "
                             f"({_tx_brief(ids, limit=10)})" for day, reason, ids in held[:5]]
                    tail = f" … и ещё диапазонов: {len(held) - 5}" if len(held) > 5 else ""
                    warn("transactions",
                         "reconcile: не гасили — переспрос не подтвердил: "
                         + "; ".join(parts) + tail)

                marked = sb.soft_delete_tx("transactions", cpk, set(confirmed)) if confirmed else 0
                # Придержанные считаются в skipped: без этого машинно читаемая часть
                # прогона (STATS → итоги, b_sync_log.records_skipped, финальный JSON-лог)
                # знала только о погашенных, а «сколько платежей осталось непроверенными»
                # жило одной прозой в error_details. Поле skipped у записи есть с самого
                # начала (Stats.add заводит все четыре нулями), нынешние читатели —
                # report(), sync_log_finish, _save_final_log — суммируют его как обычно.
                held_n = sum(len(ids) for _, _, ids in held)
                STATS.add("tx_reconcile", fetched=len(our_ids),
                          upserted=len(confirmed), skipped=held_n)
                if confirmed:
                    note("transactions",
                         f"reconcile: погашено {len(confirmed)} «исчезнувших» "
                         f"(сверка по дням {date_lo}…{date_hi} excl, company={cpk}, "
                         f"{'DRY_RUN — без записи' if DRY_RUN else f'обновлено {marked}'}): "
                         f"{_tx_brief(confirmed, days=confirmed)}")
                else:
                    ok("transactions",
                       f"reconcile: гасить нечего — все {len(vanished)} кандидатов "
                       f"переспрос оставил живыми или придержал (company={cpk})")
    else:
        info("transactions",
             "reconcile: пропущен — выгрузка окна неполная (обход окна кассы завершился "
             "отказом, причина — в строке ошибки выше)")


# =============================================================================
# ORPHAN DETECTION — ленивая загрузка справочников по новым FK-ID
# =============================================================================

def detect_orphan_ids(sb, cpk, visit_data, tx_data):
    """Анализирует свежие визиты и транзакции на наличие неизвестных FK.
    Возвращает set триггеров: {'employees','services','products','accounts'}."""
    triggers = set()

    new_staff_ids, new_service_ids, new_good_ids = set(), set(), set()
    for v in visit_data:
        staff = v.get("staff") or {}
        new_staff_ids.add(safe_int(staff.get("id") if isinstance(staff, dict) else v.get("staff_id")))
        for s in (v.get("services") or []):
            new_service_ids.add(safe_int(s.get("id") or s.get("service_id")))
        for g in (v.get("goods_transactions") or []):
            new_good_ids.add(safe_int(g.get("good_id") or g.get("id")))
    new_staff_ids.discard(None)
    new_service_ids.discard(None)
    new_good_ids.discard(None)

    new_account_ids = set()
    for t in tx_data:
        acc = t.get("account") or {}
        new_account_ids.add(safe_int(acc.get("id") if isinstance(acc, dict) else None))
        master_id = safe_int((t.get("master") or {}).get("id") if isinstance(t.get("master"), dict) else None)
        if master_id: new_staff_ids.add(master_id)
    new_account_ids.discard(None)

    existing_staff = set(r["altegio_staff_id"] for r in sb.select_ids("b_employee","altegio_staff_id",cpk))
    existing_services = set(r["altegio_service_id"] for r in sb.select_ids("b_service","altegio_service_id",cpk))
    existing_goods = set(r["altegio_good_id"] for r in sb.select_ids("b_product","altegio_good_id",cpk))
    existing_accounts = set(r["altegio_account_id"] for r in sb.select_ids("b_account","altegio_account_id",cpk))

    orphan_staff = new_staff_ids - existing_staff
    orphan_services = new_service_ids - existing_services
    orphan_goods = new_good_ids - existing_goods
    orphan_accounts = new_account_ids - existing_accounts

    if orphan_staff:
        triggers.add("employees")
        info("orphan", f"Новые staff_id: {orphan_staff}")
    if orphan_services:
        triggers.add("services")
        info("orphan", f"Новые service_id: {orphan_services}")
    if orphan_goods:
        triggers.add("products")
        info("orphan", f"Новые good_id: {orphan_goods}")
    if orphan_accounts:
        triggers.add("accounts")
        info("orphan", f"Новые account_id: {orphan_accounts}")

    if not triggers:
        ok("orphan", "Orphan-ID не обнаружены — справочники актуальны")
    else:
        info("orphan", f"Триггеры загрузки справочников: {triggers}")

    return triggers


_COMPANY_RESULTS = []

def _save_log(company_id=""):
    """Пишем per-company файл (если company_id задан)."""
    data = {"run_at":now_iso(),"config":{"company_id":company_id,"date_from":DATE_FROM,
        "date_to":DATE_TO,"dry_run":DRY_RUN,"incremental":INCREMENTAL,
        "clear_tables":CLEAR_TABLES,"sync_mode":SYNC_MODE,
        "last_sync_at":_LAST_SYNC_AT},"stats":dict(STATS.d),
        "errors":_ERRORS,"warnings":_WARNINGS}
    if company_id:
        fname = f"b_sync_altegio_log_{company_id}.json"
        try:
            with open(fname,"w",encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False, indent=2)
            print(f"\n  JSON-лог → {fname}")
        except Exception as e:
            print(f"  Не удалось сохранить лог {fname}: {e}")


def _company_error_count(cr):
    """Сумма обоих каналов ошибок компании — симметрично errors_count из sync_log_finish
    (total[errors] из пер-табличного STATS + глобальный _ERRORS). Бейдж краснеет на тот же
    провал, что журнал и exit code: поле errors несёт _ERRORS, stats — пер-табличные ошибки
    (например, синк лояльности пишет ошибки в STATS, минуя _ERRORS)."""
    n = cr.get("errors", 0)
    for s in cr.get("stats", {}).values():
        if isinstance(s, dict):
            n += s.get("errors", 0)
    return n


def _save_final_log(companies_total, elapsed):
    """Финальный общий лог b_sync_altegio_log.json со сводкой по всем компаниям."""
    total_stats = {}
    for cr in _COMPANY_RESULTS:
        for tbl, s in cr.get("stats", {}).items():
            if not isinstance(s, dict):
                continue
            if tbl not in total_stats:
                total_stats[tbl] = dict(fetched=0, upserted=0, skipped=0, errors=0)
            for k in ("fetched", "upserted", "skipped", "errors"):
                total_stats[tbl][k] += s.get(k, 0)

    total_errors = sum(_company_error_count(cr) for cr in _COMPANY_RESULTS)
    total_warnings = sum(cr.get("warnings", 0) for cr in _COMPANY_RESULTS)

    data = {
        "run_at": now_iso(),
        "config": {
            "sync_mode": SYNC_MODE, "dry_run": DRY_RUN,
            "incremental": INCREMENTAL, "clear_tables": CLEAR_TABLES,
        },
        "stats": total_stats,
        "errors": total_errors,
        "warnings": total_warnings,
        "elapsed_s": round(elapsed, 1),
        "companies_total": companies_total,
        "companies": _COMPANY_RESULTS,
    }
    fname = "b_sync_altegio_log.json"
    try:
        with open(fname, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        print(f"\n  Финальный JSON-лог → {fname}")
    except Exception as e:
        print(f"  Не удалось сохранить лог {fname}: {e}")

def _run_fast(api, sb, cpk):
    """mode=fast: горячие данные + orphan detection + ленивые справочники."""
    hdr("MODE = FAST  (горячие данные)")
    sid = _SYNC_LOG_ID

    # --- group: clients ---
    _set_progress_group("clients", sb)
    _sync_log_update_group(sb, sid, "clients", "running")
    phase5_clients(api, sb, cpk)
    _sync_log_update_group(sb, sid, "clients", "done", _GROUP_UPSERTED)

    # --- group: visits ---
    _set_progress_group("visits", sb)
    _sync_log_update_group(sb, sid, "visits", "running")
    phase6_visits(api, sb, cpk)
    phase6b_upcoming(api, sb, cpk)
    _sync_log_update_group(sb, sid, "visits", "done", _GROUP_UPSERTED)

    # --- group: financials ---
    _set_progress_group("financials", sb)
    _sync_log_update_group(sb, sid, "financials", "running")
    phase9_transactions(api, sb, cpk)
    _sync_log_update_group(sb, sid, "financials", "done", _GROUP_UPSERTED)

    # --- group: references (orphan detection → сотрудники + справочники) ---
    _set_progress_group("references", sb)
    _sync_log_update_group(sb, sid, "references", "running")

    info("fast", "Orphan detection — проверка FK в свежих данных...")
    visit_raw = []
    tx_raw = []

    visit_stat = STATS.d.get("visits", {})
    tx_stat = STATS.d.get("transactions", {})
    has_orphan_data = visit_stat.get("fetched", 0) > 0 or tx_stat.get("fetched", 0) > 0

    if has_orphan_data:
        try:
            t0 = time.monotonic()
            vr = sb.client.table("b_visit").select(
                "altegio_staff_id,raw_data"
            ).eq("company_id", cpk).gte("visit_date", DATE_FROM).execute()
            visit_raw = [r.get("raw_data", {}) for r in (vr.data or []) if r.get("raw_data")]
            ms = (time.monotonic()-t0)*1000
            info("fast", f"Визитов для orphan check: {len(visit_raw)}  ({ms:.0f}ms)")
        except Exception as e:
            warn("fast", f"Не удалось загрузить визиты для orphan: {e}")

        try:
            t0 = time.monotonic()
            tr = sb.client.table("b_transaction").select(
                "raw_data"
            ).eq("company_id", cpk).gte("tx_date", DATE_FROM + "T00:00:00").execute()
            tx_raw = [r.get("raw_data", {}) for r in (tr.data or []) if r.get("raw_data")]
            ms = (time.monotonic()-t0)*1000
            info("fast", f"Транзакций для orphan check: {len(tx_raw)}  ({ms:.0f}ms)")
        except Exception as e:
            warn("fast", f"Не удалось загрузить транзакции для orphan: {e}")

        triggers = detect_orphan_ids(sb, cpk, visit_raw, tx_raw)

        if "employees" in triggers:
            phase2_employees(api, sb, cpk)
        if "services" in triggers:
            phase3_categories(api, sb, cpk)
            phase4_services(api, sb, cpk)
        if "products" in triggers:
            phase7a_product_categories(api, sb, cpk)
            phase7_products(api, sb, cpk)
        if "accounts" in triggers:
            phase8_accounts(api, sb, cpk)
    else:
        ok("fast", "Нет новых данных — orphan detection пропущен")

    phase14_staff_schedule(api, sb, cpk)

    _sync_log_update_group(sb, sid, "references", "done", _GROUP_UPSERTED)

    _set_progress_group(None)


def _run_full(api, sb, cpk):
    """mode=full: все 15 фаз (ночной режим).
    Группы обрабатываются строго последовательно: каждая running → done
    перед началом следующей.
    """
    hdr("MODE = FULL  (все фазы)")
    sid = _SYNC_LOG_ID
    if CLEAR_TABLES: phase1b_clear(sb, cpk)

    # ── group: clients ──
    _set_progress_group("clients", sb)
    _sync_log_update_group(sb, sid, "clients", "running")
    phase5_clients(api, sb, cpk)
    _sync_log_update_group(sb, sid, "clients", "done", _GROUP_UPSERTED)

    # ── group: visits ──
    _set_progress_group("visits", sb)
    _sync_log_update_group(sb, sid, "visits", "running")
    phase6_visits(api, sb, cpk)
    phase6b_upcoming(api, sb, cpk)
    # Проход прошедших дней — только здесь, в полном режиме, и внутри группы visits: она
    # кончается уже с погашенными записями (ARCH-056 FR-18).
    phase6c_deleted_past(api, sb, cpk)
    _sync_log_update_group(sb, sid, "visits", "done", _GROUP_UPSERTED)

    # ── group: financials ──
    _set_progress_group("financials", sb)
    _sync_log_update_group(sb, sid, "financials", "running")
    phase8_accounts(api, sb, cpk)
    phase9_transactions(api, sb, cpk)
    phase13_storage_transactions(api, sb, cpk)
    _sync_log_update_group(sb, sid, "financials", "done", _GROUP_UPSERTED)

    # ── group: references (сотрудники + справочники) ──
    _set_progress_group("references", sb)
    _sync_log_update_group(sb, sid, "references", "running")
    phase2_employees(api, sb, cpk)
    phase3_categories(api, sb, cpk)
    phase4_services(api, sb, cpk)
    phase7a_product_categories(api, sb, cpk)
    phase7_products(api, sb, cpk)
    phase10_resources(api, sb, cpk)
    phase11_storages(api, sb, cpk)
    phase12_reviews(api, sb, cpk)
    phase14_staff_schedule(api, sb, cpk)
    phase14b_staff_schedule_history(api, sb, cpk)
    phase15_client_loyalty(api, sb, cpk)
    _sync_log_update_group(sb, sid, "references", "done", _GROUP_UPSERTED)

    _set_progress_group(None)


def _reset_state():
    """Сброс глобальных счётчиков перед каждой компанией."""
    global _ERRORS, _WARNINGS, _LAST_SYNC_AT, _PHASE_GROUPS
    global _CURRENT_GROUP, _PROGRESS_SB, _GROUP_UPSERTED, _PROGRESS_LAST_T
    global _REJECTED_RUN, _ISOLATE_OFF, _SYNC_LOG_ID
    STATS.d.clear()
    _LOG.clear()
    _ERRORS   = 0
    _WARNINGS = 0
    _REJECTED_RUN = 0
    _ISOLATE_OFF  = False
    _LAST_SYNC_AT = None
    _PHASE_GROUPS = {}
    _CURRENT_GROUP = None
    _PROGRESS_SB = None
    _GROUP_UPSERTED = 0
    _PROGRESS_LAST_T = 0.0
    # Номер строки журнала загрузок ставит только удачная вставка (sync_log_init): не сброшенный,
    # он отдал бы ход салона, чья строка не создалась, строке прошлого салона (долг F43).
    _SYNC_LOG_ID = None


def _drop_editions_without_altegio(sb, companies):
    """Убирает из отбора салоны редакций, которым Altegio не положен по продукту.

    Амиграм работает без Altegio вовсе: у такого салона нет и не будет ни внешнего
    идентификатора, ни токенов. До этого фильтра он проходил весь путь до проверки
    токенов, пропускался и оставлял запись 'skipped' в b_sync_log — каждый заход,
    ночной и быстрый. На боевой это дало 306 холостых записей за 53 дня одним
    салоном: 96% всего содержимого error_details и лишний вес журналу загрузок,
    по которому считается счётчик прогонов служебного экрана.

    Салон, которому Altegio ПОЛОЖЕН, но не настроен (нет токенов), фильтр НЕ трогает —
    там пропуск остаётся видимым, это реальная проблема настройки.

    Ошибка чтения редакций не должна ронять выгрузку: не смогли прочитать —
    работаем по всему списку, как раньше.
    """
    ids = [c["company_id"] for c in companies]
    if not ids:
        return companies
    try:
        rows = (sb.client.table("b_company_ext")
                .select("company_id,edition")
                .in_("company_id", ids).execute().data or [])
    except Exception as e:
        warn("init", f"Не удалось прочитать редакции компаний: {e} — фильтр не применён")
        return companies
    global _SKIPPED_BY_EDITION
    skip_ids = {r["company_id"] for r in rows
                if (r.get("edition") or "") in EDITIONS_WITHOUT_ALTEGIO}
    if not skip_ids:
        return companies
    _SKIPPED_BY_EDITION = len(skip_ids)
    kept = [c for c in companies if c["company_id"] not in skip_ids]
    info("init", f"Вне обмена по редакции ({'/'.join(sorted(EDITIONS_WITHOUT_ALTEGIO))}): "
                 f"{len(skip_ids)} — {sorted(skip_ids)}")
    return kept


def _drop_app_disconnected(sb, companies):
    """Убирает из отбора салоны витрины Altegio, снявшие или заморозившие приложение.

    Такой салон в режиме «только просмотр» (ARCH-023 §17.8): ключ доступа у него стёрт
    при отключении, и до этого фильтра он проходил путь до проверки токенов и считался
    в сводке прогона ошибкой — каждый заход, пока салон не вернётся (карточка NE4).
    Условие то же, что у сервера, — `isAppDisconnected` в server/services/app-disconnect.ts:
    пришёл из витрины и статус 'disconnected' или 'trial_expired'. Салоны прямого пути и
    Амиграма не трогаются.

    Ошибка чтения признака не должна ронять выгрузку: не смогли прочитать (в том числе
    на базе без патча 552) — работаем по всему списку, как раньше.
    """
    ids = [c["company_id"] for c in companies]
    if not ids:
        return companies
    try:
        rows = (sb.client.table("b_company")
                .select("company_id,connection_source,marketplace_status")
                .in_("company_id", ids).execute().data or [])
    except Exception as e:
        warn("init", f"Не удалось прочитать признак витрины компаний: {e} — фильтр не применён")
        return companies
    global _SKIPPED_APP_DISCONNECTED
    skip_ids = {r["company_id"] for r in rows
                if r.get("connection_source") == "marketplace"
                and r.get("marketplace_status") in ("disconnected", "trial_expired")}
    if not skip_ids:
        return companies
    _SKIPPED_APP_DISCONNECTED = len(skip_ids)
    kept = [c for c in companies if c["company_id"] not in skip_ids]
    info("init", f"Вне обмена — приложение снято в Altegio: {len(skip_ids)} — {sorted(skip_ids)}")
    return kept


def _resolve_companies(sb):
    """
    Возвращает список активных компаний с токенами из b_company.
    SYNC_COMPANIES="all"  → все активные компании
    SYNC_COMPANIES="1,2"  → только company_id IN (1, 2)
    Салоны редакций без Altegio и салоны витрины, снявшие приложение, отсеиваются
    отдельными шагами.
    """
    try:
        query = (sb.client.table("b_company")
                 .select("company_id,altegio_company_id,title,"
                         "altegio_partner_token,altegio_user_token")
                 .eq("is_active", True))
        if SYNC_COMPANIES.lower() != "all":
            ids = [int(x.strip()) for x in SYNC_COMPANIES.split(",")
                   if x.strip().isdigit()]
            if not ids:
                err("init", f"SYNC_COMPANIES='{SYNC_COMPANIES}' — не удалось разобрать ID")
                return []
            query = query.in_("company_id", ids)
        companies = (query.order("company_id").execute().data or [])
        return _drop_app_disconnected(sb, _drop_editions_without_altegio(sb, companies))
    except Exception as e:
        err("init", f"Ошибка загрузки b_company: {e}")
        return []


def _read_salon_tokens(sb, company_id):
    """Свежая пара ключей салона из его строки: (ключ партнёра, ключ пользователя).

    Ключ салона витрины часовой, сервер меняет его в строке раз в час (серия altegio_oauth),
    а список салонов прогон читает один раз в начале: к салону, до которого очередь дошла
    через час, ключ из начала прогона приходит уже мёртвым. Поэтому ключ перечитывается
    перед каждым салоном и ещё раз — после отказа «нет доступа» (класс Altegio).
    Возвращает None, если строку прочитать не удалось: решение, что делать без свежего
    ключа, принимает вызывающий."""
    try:
        rows = (sb.client.table("b_company")
                .select("altegio_partner_token,altegio_user_token")
                .eq("company_id", company_id)
                .limit(1).execute().data or [])
    except Exception:
        return None
    if not rows:
        return None
    row = rows[0]
    return ((row.get("altegio_partner_token") or P_TOKEN or "").strip(),
            (row.get("altegio_user_token") or "").strip())


def _write_skipped_log(sb, company_id, reason, status="skipped"):
    """Запись салона, до загрузки которого дело не дошло, в b_sync_log: 'skipped' (нет токенов /
    явно исключена) либо 'failed' — отказ «нет доступа» в предпроверке и после перечитанного
    ключа: по 'failed' горит сигнал суперадмину «обмен падал сегодня»."""
    if DRY_RUN:
        dry_log("synclog", f"SKIP company_id={company_id} status={status} reason={reason}")
        return
    try:
        sync_type = "fast" if SYNC_MODE == "fast" else "sync"
        _sync_log_insert(sb, {
            "company_id":   company_id,
            "sync_type":    sync_type,
            "started_at":   now_iso(),
            "finished_at":  now_iso(),
            "status":       status,
            "triggered_by": "github_actions" if GH_RUN_ID else "manual",
            "run_id":       GH_RUN_ID or None,
            "dry_run":      DRY_RUN,
            "error_details": reason,
        })
        info("synclog", f"b_sync_log {status} company_id={company_id}: {reason}")
    except Exception as e:
        warn("synclog", f"Не удалось записать {status} log: {e}")


@etl_debug_log.guarded
def main():
    global DATE_FROM, DATE_TO
    t_start = time.monotonic()
    # Часть прогона разбирается здесь, но выход при ошибке — ниже, после проверки ключей базы
    # и до первого обращения к базе: неверная часть не трогает ни одного салона.
    try:
        part_k, part_n = _parse_sync_part(SYNC_PART)
        part_error = None
        etl_debug_log.set_part(part_k, part_n)
    except ValueError as e:
        part_k = part_n = None
        part_error = str(e)
    hdr(f"b_sync_altegio  |  SaaS v6.0  |  multi-company  |  mode={SYNC_MODE}")
    print(f"  SYNC_MODE       : {SYNC_MODE}")
    print(f"  DRY_RUN         : {DRY_RUN}")
    print(f"  CLEAR_TABLES    : {CLEAR_TABLES}")
    print(f"  SYNC_COMPANIES  : {SYNC_COMPANIES}")
    print(f"  SYNC_PART       : {part_k}/{part_n}" if part_error is None
          else f"  SYNC_PART       : {SYNC_PART!r} (неверно)")
    print(f"  ORDER_KIND      : {ORDER_KIND}")
    print(f"  API_PAUSE       : {API_PAUSE}")
    # Адрес базы не пишется и в отладочный журнал: в тихом режиме его место — «задан»
    print(f"  SB_URL          : {'задан' if etl_debug_log.is_quiet() and SB_URL else SB_URL[:40] + '...'}")

    # Запрошенный снаружи размер страницы больше потолка — работаем на потолке, но
    # говорим об этом вслух: человек, задавший 500 осознанно (поле page_size рабочего
    # процесса), должен понять, почему получил PAGE_SIZE_CAP, а не гадать.
    if _PAGE_SIZE_REQUESTED > PAGE_SIZE_CAP:
        warn("main", f"SYNC_PAGE_SIZE={_PAGE_SIZE_REQUESTED} больше потолка "
                     f"{PAGE_SIZE_CAP} — взято {PAGE_SIZE}: при большем count Altegio "
                     f"молча урезает выдачу, и сверка-по-отсутствию погасила бы "
                     f"недополученные записи как «исчезнувшие»")

    # То же самое для страницы транзакций. Потолок здесь стоит на границе
    # проверенного (см. TX_PAGE_SIZE_CAP): за 5000 живой пробы не было, а на
    # непроверенном размере короткая первая страница прошла бы за полное окно.
    if _TX_PAGE_SIZE_REQUESTED > TX_PAGE_SIZE_CAP:
        warn("main", f"SYNC_TX_PAGE_SIZE={_TX_PAGE_SIZE_REQUESTED} больше потолка "
                     f"{TX_PAGE_SIZE_CAP} — взято {TX_PAGE_SIZE}: за этой границей "
                     f"поведение ручки /transactions не проверено, а при молчаливой "
                     f"обрезке короткая первая страница прошла бы за полное окно "
                     f"и сверка погасила бы живые платежи")

    # Выходы до первого салона: в журнал задания — код общего провала (закрытый список в
    # etl/etl_debug_log.py), текст причины остаётся в выводе и уходит писателю `etl`.
    if not SB_URL or not SB_KEY:
        print("FATAL: SUPABASE_URL или SUPABASE_KEY не заданы")
        etl_debug_log.fail("no_db_keys"); sys.exit(1)

    if part_error is not None:
        err("main", f"{part_error} — прогон не начат, ни один салон не тронут")
        etl_debug_log.fail("bad_part"); sys.exit(1)

    # Стирание данных салона из задания GitHub запрещено: отказ до первого обращения к базе.
    if CLEAR_TABLES and IN_GITHUB_ACTIONS:
        err("main", "SYNC_CLEAR_TABLES=1 в задании GitHub Actions — стирать данные салона отсюда "
                    "нельзя; прогон не начат, ни один салон не тронут")
        etl_debug_log.fail("clear_refused"); sys.exit(1)

    sb = SB(SB_URL, SB_KEY)
    etl_debug_log.attach_client(sb.client)    # ход работы — в b_debug_log (только при ETL_QUIET=1)
    if not sb.ping():
        err("main", "Supabase недоступен")
        etl_debug_log.fail("db_unreachable"); sys.exit(1)

    companies = _resolve_companies(sb)
    if not companies:
        # «Отобранных салонов нет» и «все отобранные вне обмена по редакции» — разные
        # исходы. Второй штатный: суперадмин может нажать запуск обмена на салоне
        # Амиграм, а на стенде активными бывают только такие салоны. Красить прогон
        # в провал и советовать «проверьте b_company» в этом случае — врать.
        if _SKIPPED_BY_EDITION or _SKIPPED_APP_DISCONNECTED:
            info("main", f"Все отобранные салоны вне обмена: по редакции "
                         f"{_SKIPPED_BY_EDITION}, приложение снято в Altegio "
                         f"{_SKIPPED_APP_DISCONNECTED} — работы нет")
            etl_debug_log.skeleton_sync(part_k, part_n, 0, 0, 0, time.monotonic() - t_start)
            sys.exit(0)
        err("main", "Нет компаний для синхронизации — проверьте b_company и SYNC_COMPANIES")
        etl_debug_log.fail("no_companies"); sys.exit(1)

    # Отбор по части — после всех отсевов `_resolve_companies` и всегда, и при «all», и при
    # названных салонах: так при любой ошибке задания салон грузится ровно одной частью.
    # Пустая часть (салонов меньше частей) — штатный успех, а не провал.
    companies = [c for c in companies if int(c["company_id"]) % part_n == part_k - 1]
    if not companies:
        info("main", f"часть {part_k} из {part_n}: салонов нет — работы нет")
        etl_debug_log.skeleton_sync(part_k, part_n, 0, 0, 0, time.monotonic() - t_start)
        sys.exit(0)

    info("main", f"Компаний для синхронизации: {len(companies)} (часть {part_k} из {part_n})")
    for c in companies:
        info("main", f"  · company_id={c['company_id']}  {c.get('title','?')}")

    # Сохраняем исходные даты из env (сбрасываем для каждой компании)
    date_from_env = DATE_FROM
    date_to_env   = DATE_TO
    total_errors  = 0
    results_from  = len(_COMPANY_RESULTS)    # итоги этого прогона — для скелета

    for company in companies:
        company_id    = company["company_id"]
        altegio_id    = str(company["altegio_company_id"])
        company_title = company.get("title", "?")
        # Ключ — свежий, из строки салона прямо сейчас, а не из списка начала прогона: часовой
        # ключ витрины к этому салону мог смениться (_read_salon_tokens). Не прочиталось —
        # ключ из начала прогона, с предупреждением ниже, после сброса счётчиков салона.
        fresh_tokens  = _read_salon_tokens(sb, company_id)
        if fresh_tokens is not None:
            p_token, u_token = fresh_tokens
        else:
            p_token   = (company.get("altegio_partner_token") or P_TOKEN or "").strip()
            u_token   = (company.get("altegio_user_token")    or "").strip()
        etl_debug_log.set_company(company_id)    # номер салона в каждой строке отладочного журнала

        print(f"\n{'╔'+'═'*(W-2)+'╗'}")
        print(f"  КОМПАНИЯ: {company_title}  (altegio_id={altegio_id}, company_id={company_id})")
        print(f"{'╚'+'═'*(W-2)+'╝'}")

        if not p_token or not u_token:
            # Ключ был в начале прогона и стёрт к очереди салона — салон снял приложение посреди
            # прогона: штатный исход, как отсев снявших приложение в начале (карточка NE4), а не
            # ошибка настройки.
            token_gone = (fresh_tokens is not None and p_token and not u_token
                          and (company.get("altegio_user_token") or "").strip())
            missing = []
            if not p_token: missing.append("altegio_partner_token")
            if not u_token: missing.append("altegio_user_token")
            if token_gone:
                reason = "Ключ пользователя стёрт во время прогона — приложение снято в Altegio"
            else:
                reason = f"Не заданы в b_company: {', '.join(missing)}"
            warn("main", f"Компания '{company_title}' (id={company_id}): {reason} — пропускаем")
            _write_skipped_log(sb, company_id, reason)
            _COMPANY_RESULTS.append({
                "company_id": company_id, "title": company_title,
                "altegio_id": altegio_id,
                "status": "skipped", "reason": reason,
                "stats": {}, "errors": 0 if token_gone else 1,
                "warnings": 1 if token_gone else 0,
            })
            continue

        _reset_state()
        _warn_bad_env()
        if fresh_tokens is None:
            warn("main", "ключ салона перед салоном не перечитался из базы — взят ключ "
                         "из начала прогона")
        DATE_FROM = date_from_env
        DATE_TO   = date_to_env
        sync_id   = None

        try:
            api = Altegio(altegio_id, p_token, u_token,
                          reread=lambda cid=company_id: _read_salon_tokens(sb, cid))
            if not phase0_preflight(api, sb):
                # Отказ «нет доступа» и после перечитанного ключа — ключ салона мёртв (у салона
                # витрины — не сменился часовой ключ): это ошибка прогона, а не тихий пропуск,
                # иначе все салоны витрины выпали бы из ночи при зелёном итоге.
                refused = getattr(api, "auth_refused", 0) > 0
                if refused:
                    reason = (f"Preflight не пройден для altegio_id={altegio_id} — "
                              f"Altegio отказал «нет доступа» (401) и после перечитанного ключа")
                    total_errors += 1
                else:
                    reason = (f"Preflight не пройден для altegio_id={altegio_id} — "
                              f"API недоступен или компания не существует в Altegio")
                    warn("main", reason)
                _write_skipped_log(sb, company_id, reason,
                                   status="failed" if refused else "skipped")
                _COMPANY_RESULTS.append({
                    "company_id": company_id, "title": company_title,
                    "altegio_id": altegio_id,
                    "status": "error" if refused else "skipped", "reason": reason,
                    "stats": {}, "errors": 1 if refused else 0,
                    "warnings": 0 if refused else 1,
                })
                _save_log(company_id)
                continue
            cpk = phase1_company(api, sb)
            if cpk is None:
                reason = (f"company_id не получен после upsert b_company "
                          f"(altegio_id={altegio_id})")
                err("main", reason)
                _write_skipped_log(sb, company_id, reason)
                total_errors += 1
                _COMPANY_RESULTS.append({
                    "company_id": company_id, "title": company_title,
                    "altegio_id": altegio_id,
                    "status": "error", "reason": reason,
                    "stats": {}, "errors": 1, "warnings": 0,
                })
                _save_log(company_id)
                continue
            resolve_dates(sb, cpk)
            sync_id = sync_log_init(sb, cpk)
            _sync_log_update_group(sb, sync_id, "connected", "done")

            if SYNC_MODE == "fast":
                _run_fast(api, sb, cpk)
            else:
                _run_full(api, sb, cpk)

        except KeyboardInterrupt:
            warn("main", "Прервано вручную")
            sync_log_error(sb, sync_id, "KeyboardInterrupt")
            _COMPANY_RESULTS.append({
                "company_id": company_id, "title": company_title,
                "altegio_id": altegio_id,
                "status": "interrupted", "reason": "KeyboardInterrupt",
                "stats": dict(STATS.d), "errors": _ERRORS, "warnings": _WARNINGS,
            })
            _save_log(company_id)
            break
        except Exception as e:
            tb = traceback.format_exc()
            reason = f"{e}"
            err("main", f"Ошибка компании '{company_title}' "
                        f"(id={company_id}, altegio_id={altegio_id}): {e}")
            sync_log_error(sb, sync_id, tb)
            total_errors += 1
            _COMPANY_RESULTS.append({
                "company_id": company_id, "title": company_title,
                "altegio_id": altegio_id,
                "status": "error", "reason": reason,
                "stats": dict(STATS.d), "errors": _ERRORS + 1, "warnings": _WARNINGS,
            })
            _save_log(company_id)
            continue
        else:
            sync_log_finish(sb, sync_id)

        has_err = STATS.report()
        # Вердикт failed — симметрично sync_log_finish (failed если total[errors]>0 OR _ERRORS>0):
        # has_err покрывает пер-табличный канал (STATS), _ERRORS — глобальный (err()).
        # Раньше учитывался только has_err → ошибка через err() без падения давала зелёный exit.
        company_failed = has_err or _ERRORS > 0
        if company_failed:
            total_errors += 1
        _COMPANY_RESULTS.append({
            "company_id": company_id, "title": company_title,
            "altegio_id": altegio_id,
            "status": "error" if company_failed else "success",
            "reason": None,
            "stats": dict(STATS.d), "errors": _ERRORS, "warnings": _WARNINGS,
        })
        _save_log(company_id)

    etl_debug_log.set_company(None)
    elapsed = time.monotonic() - t_start
    print(f"\n  Общее время: {elapsed:.1f}s  (mode={SYNC_MODE}, компаний={len(companies)})")

    _save_final_log(len(companies), elapsed)

    # Скелет — единственное, что тихий режим оставляет в журнале задания, кроме кода провала
    success_count = sum(1 for cr in _COMPANY_RESULTS[results_from:] if cr.get("status") == "success")
    etl_debug_log.skeleton_sync(part_k, part_n, len(companies), success_count, total_errors, elapsed)

    sys.exit(1 if total_errors else 0)

if __name__ == "__main__":
    main()

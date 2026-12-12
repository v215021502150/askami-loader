#!/usr/bin/env python3
"""
loader_home.py  |  где живёт загрузчик этой среды (первая работа заданий загрузчика)
=============================================================================
ЗАЧЕМ. Загрузчик (две программы и четыре задания) лежит в двух хранилищах GitHub: прежнем закрытом
и открытом, куда его копирует задание копирования. Одна среда должна грузиться из одного из них,
а не из обоих сразу. Где именно — одна строка в базе среды, таблица `b_loader_home` (колонка `repo`,
вид «владелец/имя»). Эта программа — первая работа каждого задания загрузчика: читает строку,
сравнивает с хранилищем, в котором запущена, и кладёт в выход работы `here=true` или `here=false`.
Прочие работы задания идут только при `here=true`; в «чужом» хранилище они пропускаются.

КАК РЕШАЕТ. Три исхода чтения, и различаются они по ответу базы:
  · строка прочитана, вид верный — здесь, если она равна хранилищу запуска (регистр не важен);
  · таблицы переключателя нет (ответ базы «неизвестная таблица»: код PGRST205 или 42P01 в теле
    ответа 404; прочие 404 — не он) — до патча переключателя работает прежнее закрытое хранилище,
    остальные нет. Так до переключения всё идёт, как шло;
  · прочитать не вышло — сеть, ответ 5xx после трёх обращений, нет SUPABASE_URL или SUPABASE_KEY,
    отказ в доступе, неверный вид значения, пустой ответ — не работает НИКТО: выход работы
    `here=false`, код возврата 1, прогон красный. Молчаливо «пропустить загрузку» нельзя: её
    отсутствие должно быть видно.

ЧТО ПЕЧАТАЕТ. В журнал задания — одну из четырёх строк ниже, и ничего больше: ни адреса базы, ни
ключа, ни текста ответа. Код возврата: 0 — решение принято (здесь, не здесь, таблицы нет); 1 — не
прочитано.

ЧТО ЧИТАЕТ ИЗ СРЕДЫ. SUPABASE_URL, SUPABASE_KEY (ключ среды), GITHUB_REPOSITORY, GITHUB_OUTPUT —
последние два ставит сама площадка. Программа не пишет в базу и не ходит никуда, кроме базы среды.
=============================================================================
"""

import os
import re
import sys
import time

# Прежнее закрытое хранилище: пока таблицы переключателя нет, загрузчик живёт здесь.
# Та же константа стоит в службе заказа приложения (server/services/sync-order.ts,
# PREVIOUS_LOADER_REPO) и в начальной строке патча 677 — править все три вместе; сличает их
# проба scripts/loader-publish-guard-check.py.
PREVIOUS_LOADER_REPO = "v215021502150/SalonBI"

# Вид значения тот же, что проверяет база у колонки b_loader_home.repo: «владелец/имя», имена «.» и «..» не годятся
REPO_RE = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$")

# Коды тела ответа 404, означающие «такой таблицы нет» (PostgREST: PGRST205 — таблицы нет в кэше схемы,
# 42P01 — undefined_table у прежних версий). Любой другой 404 (неверный адрес, чужой ответ) — не он.
MISSING_TABLE_CODES = ("PGRST205", "42P01")

STATE_ROW = "row"            # строка прочитана
STATE_NO_TABLE = "no_table"  # таблицы переключателя нет
STATE_UNREAD = "unread"      # прочитать не вышло

MSG_HERE = "загрузчик этой среды — здесь"
MSG_OTHER = "загрузчик этой среды — в другом хранилище, работа выходит"
MSG_NO_TABLE = "таблицы переключателя нет — работает прежнее хранилище"
MSG_UNREAD = "переключатель не прочитан — загрузка не идёт"

ATTEMPTS = 3         # обращений к базе при сбое сети или ответе 5xx
PAUSE_SEC = 3        # пауза между обращениями
TIMEOUT_SEC = 15     # потолок одного обращения


def valid_repo(value):
    """Годится ли значение как «владелец/имя»: вид верный, имена «.» и «..» не допускаются."""
    if not REPO_RE.match(value):
        return False
    return all(part not in (".", "..") for part in value.split("/"))


def is_missing_table(resp):
    """Ответ 404 говорит «таблицы нет» (по коду в теле), а не «нет такого адреса»."""
    try:
        body = resp.json()
    except Exception:
        return False
    return isinstance(body, dict) and body.get("code") in MISSING_TABLE_CODES


def read_switch():
    """(исход чтения, значение): STATE_ROW и «владелец/имя»; STATE_NO_TABLE и None; STATE_UNREAD и None."""
    url = (os.environ.get("SUPABASE_URL") or "").strip().rstrip("/")
    key = (os.environ.get("SUPABASE_KEY") or "").strip()
    if not url or not key:
        return STATE_UNREAD, None
    try:
        import requests
    except Exception:
        return STATE_UNREAD, None
    headers = {"apikey": key, "Authorization": f"Bearer {key}", "Accept": "application/json"}
    rows = None
    for attempt in range(ATTEMPTS):
        try:
            resp = requests.get(
                f"{url}/rest/v1/b_loader_home",
                params={"id": "eq.1", "select": "repo"},
                headers=headers,
                timeout=TIMEOUT_SEC,
            )
            if resp.status_code == 200:
                rows = resp.json()
                break
            if resp.status_code == 404 and is_missing_table(resp):
                return STATE_NO_TABLE, None
            if resp.status_code < 500 and resp.status_code != 429:
                return STATE_UNREAD, None    # нет доступа, чужой 404 и прочее — повторять нечего
        except Exception:
            pass
        if attempt + 1 < ATTEMPTS:
            time.sleep(PAUSE_SEC)
    if not isinstance(rows, list) or len(rows) != 1 or not isinstance(rows[0], dict):
        return STATE_UNREAD, None
    repo = rows[0].get("repo")
    if not isinstance(repo, str):
        return STATE_UNREAD, None
    repo = repo.strip()
    return (STATE_ROW, repo) if valid_repo(repo) else (STATE_UNREAD, None)


def decide(current, state, value=None):
    """(здесь ли загрузчик, строка для журнала) по хранилищу запуска и исходу чтения переключателя."""
    current = (current or "").strip().lower()
    if state == STATE_ROW and value:
        if current == value.lower():
            return True, MSG_HERE
        return False, MSG_OTHER
    if state == STATE_NO_TABLE:
        return current == PREVIOUS_LOADER_REPO.lower(), MSG_NO_TABLE
    return False, MSG_UNREAD


def write_output(here):
    path = os.environ.get("GITHUB_OUTPUT")
    if not path:
        return
    try:
        with open(path, "a", encoding="utf-8") as fh:
            fh.write(f"here={'true' if here else 'false'}\n")
    except OSError:
        pass


def main():
    state, value = read_switch()
    here, message = decide(os.environ.get("GITHUB_REPOSITORY"), state, value)
    write_output(here)
    print(message)
    sys.exit(1 if state == STATE_UNREAD else 0)


if __name__ == "__main__":
    main()

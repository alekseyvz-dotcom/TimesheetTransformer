from __future__ import annotations

import logging
import os
from typing import Any, Dict, Iterator, List, Mapping, Optional, Tuple

from psycopg2.extras import RealDictCursor

from timesheet_common import normalize_hours_list, normalize_spaces, normalize_tbn
from timesheet_db import (
    db_cursor,
    find_timesheet_header_id,
    get_db_connection,
    release_db_connection,
)

logger = logging.getLogger(__name__)


# ============================================================
# Настройки порций
# ============================================================

def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    try:
        return max(1, int(raw))
    except (TypeError, ValueError):
        logger.warning("Некорректное значение %s=%r, использую %s", name, raw, default)
        return default


STREAM_CHUNK_SIZE = _env_int("TIMESHEET_STREAM_CHUNK", 25)
PAGE_SIZE = _env_int("TIMESHEET_PAGE_SIZE", 40)


# ============================================================
# SQL
# ============================================================

# ctid в ORDER BY нужен только для стабильного порядка внутри страницы:
# без него OFFSET-пагинация может перескочить/продублировать строку,
# если строки с одинаковыми (fio, tbn) попали в разные страницы.
_ROWS_COLUMNS = """
    fio,
    tbn,
    hours_raw,
    total_days,
    total_hours,
    night_hours,
    overtime_day,
    overtime_night
"""

_ROWS_ORDER = "ORDER BY fio, tbn, ctid"

_HEADER_META_SQL = """
    SELECT
        h.id,
        COALESCE(h.object_id, '') AS object_id,
        COALESCE(h.object_addr, '') AS object_addr,
        COALESCE(h.department, '') AS department,
        h.year,
        h.month,
        h.user_id,
        h.object_db_id,
        COALESCE(h.lock_level, 0) AS lock_level,
        h.updated_at,
        (SELECT count(*) FROM public.timesheet_rows r WHERE r.header_id = h.id) AS row_count
    FROM public.timesheet_headers h
    WHERE h.id = %s
"""


# ============================================================
# Внутренние helpers
# ============================================================

def _as_int(value: Any) -> Optional[int]:
    return int(value) if value is not None else None


def _as_float(value: Any) -> Optional[float]:
    return float(value) if value is not None else None


def _map_header_row(row) -> Dict[str, Any]:
    """
    Заголовок читается обычным (не dict) курсором, поэтому маппинг по позициям.
    """
    return {
        "id": int(row[0]),
        "object_id": row[1] or "",
        "object_addr": row[2] or "",
        "department": row[3] or "",
        "year": int(row[4]),
        "month": int(row[5]),
        "user_id": int(row[6]),
        "object_db_id": _as_int(row[7]),
        "lock_level": int(row[8] or 0),
        "updated_at": row[9],
        "row_count": int(row[10] or 0),
    }


def _normalize_row(
    raw: Mapping[str, Any],
    year: int,
    month: int,
    with_totals: bool,
) -> Dict[str, Any]:
    """
    Приводит строку БД к тому же виду, что отдавал
    load_timesheet_rows_with_schedule_by_header_id().
    """
    hours = normalize_hours_list(raw.get("hours_raw"), int(year), int(month))

    item: Dict[str, Any] = {
        "fio": normalize_spaces(raw.get("fio") or ""),
        "tbn": normalize_tbn(raw.get("tbn")),
        "hours": hours,
        "hours_raw": list(hours),
    }

    if with_totals:
        item["total_days"] = _as_int(raw.get("total_days"))
        item["total_hours"] = _as_float(raw.get("total_hours"))
        item["night_hours"] = _as_float(raw.get("night_hours"))
        item["overtime_day"] = _as_float(raw.get("overtime_day"))
        item["overtime_night"] = _as_float(raw.get("overtime_night"))

    return item


def _load_employee_schedule_maps() -> Tuple[Dict[str, str], Dict[str, List[str]]]:
    """
    Один короткий запрос: справочник графиков для подмешивания в строки табеля.
    Логика приоритета та же, что в load_timesheet_rows_with_schedule_by_header_id:
    сначала точный матч по табельному, иначе уникальный матч по ФИО.
    """
    with db_cursor() as (_conn, cur):
        cur.execute(
            """
            SELECT fio, tbn, work_schedule
            FROM public.employees
            WHERE COALESCE(is_fired, FALSE) = FALSE
            """
        )
        rows = cur.fetchall()

    by_tbn: Dict[str, str] = {}
    by_fio: Dict[str, List[str]] = {}

    for fio, tbn, work_schedule in rows:
        fio_norm = normalize_spaces(fio or "")
        tbn_norm = normalize_tbn(tbn)
        schedule_norm = normalize_spaces(work_schedule or "")

        if tbn_norm:
            by_tbn[tbn_norm] = schedule_norm
        if fio_norm:
            by_fio.setdefault(fio_norm, []).append(schedule_norm)

    return by_tbn, by_fio


def _pick_schedule(
    item: Mapping[str, Any],
    by_tbn: Mapping[str, str],
    by_fio: Mapping[str, List[str]],
) -> str:
    tbn_norm = normalize_tbn(item.get("tbn"))
    if tbn_norm and tbn_norm in by_tbn:
        return by_tbn[tbn_norm]

    matches = by_fio.get(normalize_spaces(item.get("fio") or ""), [])
    if len(matches) == 1:
        return matches[0]

    return ""


# ============================================================
# Публичный API
# ============================================================

def load_timesheet_header_meta(object_id, object_addr, department, year, month, user_id):
    header_id = find_timesheet_header_id(
        object_id, object_addr, department, int(year), int(month), int(user_id)
    )
    if header_id is None:
        return None
    return load_timesheet_header_meta_by_id(header_id)


def count_timesheet_rows(header_id: int) -> int:
    """Количество строк в табеле — для прогресса загрузки."""
    with db_cursor() as (_conn, cur):
        cur.execute(
            "SELECT count(*) FROM public.timesheet_rows WHERE header_id = %s",
            (int(header_id),),
        )
        row = cur.fetchone()

    return int(row[0]) if row else 0


def get_timesheet_header_version(header_id: int) -> Optional[Any]:
    """
    Токен версии табеля (updated_at заголовка).

    Полезно, если загрузка идёт страницами и параллельно кто-то сохраняет:
    между страницами сверяем токен и при изменении перезапускаем загрузку,
    чтобы в гриде не оказалась смесь старого и нового состояния.
    """
    with db_cursor() as (_conn, cur):
        cur.execute(
            "SELECT updated_at FROM public.timesheet_headers WHERE id = %s",
            (int(header_id),),
        )
        row = cur.fetchone()

    return row[0] if row else None


def iter_timesheet_rows_stream(
    header_id: int,
    *,
    chunk_size: Optional[int] = None,
    year: Optional[int] = None,
    month: Optional[int] = None,
    with_totals: bool = True,
    with_schedule: bool = False,
) -> Iterator[Dict[str, Any]]:
    """
    Потоковое чтение строк через server-side (named) cursor.

    Сеть получает по `chunk_size` строк за round-trip вместо одного
    большого пакета. Память не растёт.

    ВАЖНО: пока генератор не исчерпан (или не закрыт `.close()`),
    соединение занято и транзакция открыта (idle in transaction).
    Для GUI используйте iter_timesheet_rows_paged().
    """
    header_id = int(header_id)
    chunk = max(1, int(chunk_size or STREAM_CHUNK_SIZE))

    by_tbn: Dict[str, str] = {}
    by_fio: Dict[str, List[str]] = {}
    if with_schedule:
        by_tbn, by_fio = _load_employee_schedule_maps()

    conn = get_db_connection()
    prev_autocommit = bool(getattr(conn, "autocommit", False))
    named_cur = None

    try:
        # Named cursor требует открытой транзакции. Если пул выдал соединение
        # в autocommit — временно выключаем и восстанавливаем в finally.
        if prev_autocommit:
            conn.autocommit = False

        if year is None or month is None:
            with conn.cursor() as meta_cur:
                meta_cur.execute(
                    "SELECT year, month FROM public.timesheet_headers WHERE id = %s",
                    (header_id,),
                )
                ym = meta_cur.fetchone()
            if not ym:
                return
            year, month = int(ym[0]), int(ym[1])

        named_cur = conn.cursor(
            name="ts_rows_stream",
            cursor_factory=RealDictCursor,
        )
        named_cur.itersize = chunk
        named_cur.execute(
            f"""
            SELECT {_ROWS_COLUMNS}
            FROM public.timesheet_rows
            WHERE header_id = %s
            {_ROWS_ORDER}
            """,
            (header_id,),
        )

        while True:
            batch = named_cur.fetchmany(chunk)
            if not batch:
                break

            for raw in batch:
                item = _normalize_row(raw, year, month, with_totals)
                if with_schedule:
                    item["work_schedule"] = _pick_schedule(item, by_tbn, by_fio)
                yield item

    except Exception:
        logger.exception("Ошибка потоковой загрузки строк табеля header_id=%s", header_id)
        raise

    finally:
        if named_cur is not None:
            try:
                named_cur.close()
            except Exception:
                pass

        if prev_autocommit and not getattr(conn, "closed", True):
            try:
                conn.autocommit = prev_autocommit
            except Exception:
                pass

        # rollback + возврат в пул: транзакция точно закрыта.
        release_db_connection(conn)


def iter_timesheet_rows_paged(
    header_id: int,
    *,
    page_size: Optional[int] = None,
    year: Optional[int] = None,
    month: Optional[int] = None,
    with_totals: bool = True,
    with_schedule: bool = False,
) -> Iterator[Dict[str, Any]]:
    """
    Пагинация короткими транзакциями — основной путь для GUI.

    Каждая страница:
        отдельная транзакция -> commit/rollback -> соединение в пул.
    Между страницами соединение НЕ висит в "idle in transaction",
    а в сеть уходит ровно `page_size` строк.

    Порядок: fio, tbn, ctid (стабильный, без сюрпризов на OFFSET).
    """
    header_id = int(header_id)
    size = max(1, int(page_size or PAGE_SIZE))

    by_tbn: Dict[str, str] = {}
    by_fio: Dict[str, List[str]] = {}
    if with_schedule:
        by_tbn, by_fio = _load_employee_schedule_maps()

    offset = 0
    need_ym = year is None or month is None

    while True:
        # Соединение берётся и возвращается в пул ВНУТРИ блока,
        # до того как управление уйдёт в UI (yield ниже — уже снаружи).
        with db_cursor(dict_rows=True) as (_conn, cur):
            if need_ym:
                cur.execute(
                    "SELECT year, month FROM public.timesheet_headers WHERE id = %s",
                    (header_id,),
                )
                ym = cur.fetchone()
                if not ym:
                    return
                year = int(ym["year"])
                month = int(ym["month"])
                need_ym = False

            cur.execute(
                f"""
                SELECT {_ROWS_COLUMNS}
                FROM public.timesheet_rows
                WHERE header_id = %s
                {_ROWS_ORDER}
                LIMIT %s OFFSET %s
                """,
                (header_id, size, offset),
            )
            page = cur.fetchall()

        if not page:
            return

        for raw in page:
            item = _normalize_row(raw, year, month, with_totals)
            if with_schedule:
                item["work_schedule"] = _pick_schedule(item, by_tbn, by_fio)
            yield item

        if len(page) < size:
            return

        offset += size

def load_timesheet_header_meta_by_id(header_id: int) -> Optional[Dict[str, Any]]:
    """
    Мета табеля по первичному ключу.
    Нужна там, где табель открывают из реестра и id уже известен —
    переименованное подразделение или адрес при поиске по ключу
    могут дать другой (или вообще никакой) табель.
    """
    with db_cursor() as (_conn, cur):
        cur.execute(_HEADER_META_SQL, (int(header_id),))
        row = cur.fetchone()

    if not row:
        return None

    return _map_header_row(row)

def load_timesheet_rows_chunked(
    header_id: int,
    *,
    page_size: Optional[int] = None,
    year: Optional[int] = None,
    month: Optional[int] = None,
    with_totals: bool = True,
    with_schedule: bool = False,
) -> List[List[Dict[str, Any]]]:
    """
    Для мест, где удобнее не генератор, а готовые пачки
    (серверные отчёты, сериализация в JSON, экспорт).

    Возвращает список страниц, каждая страница — список строк.
    """
    size = max(1, int(page_size or PAGE_SIZE))
    chunks: List[List[Dict[str, Any]]] = []
    current: List[Dict[str, Any]] = []

    for item in iter_timesheet_rows_paged(
        header_id,
        page_size=size,
        year=year,
        month=month,
        with_totals=with_totals,
        with_schedule=with_schedule,
    ):
        current.append(item)
        if len(current) >= size:
            chunks.append(current)
            current = []

    if current:
        chunks.append(current)

    return chunks

def to_grid_row(item: Mapping[str, Any]) -> Dict[str, Any]:
    """
    Приводит строку из iter_timesheet_rows_paged к формату
    VirtualTimesheetGrid.set_rows():
      hours   — list длиной 31, None вместо пустых ячеек;
      _totals — ключи days/hours/night_hours/ot_day/ot_night,
                ровно то, что читает _draw_row и replace_timesheet_rows;
      work_schedule — для подсказки по ФИО.
    """
    return {
        "fio": item.get("fio") or "",
        "tbn": item.get("tbn") or "",
        "hours": list(item.get("hours") or []),
        "_totals": {
            "days": item.get("total_days"),
            "hours": item.get("total_hours"),
            "night_hours": item.get("night_hours"),
            "ot_day": item.get("overtime_day"),
            "ot_night": item.get("overtime_night"),
        },
        "work_schedule": item.get("work_schedule") or "",
    }


__all__ = [
    "STREAM_CHUNK_SIZE",
    "PAGE_SIZE",
    "load_timesheet_header_meta",
    "count_timesheet_rows",
    "get_timesheet_header_version",
    "iter_timesheet_rows_stream",
    "iter_timesheet_rows_paged",
    "load_timesheet_rows_chunked",
    "load_timesheet_header_meta_by_id",
]

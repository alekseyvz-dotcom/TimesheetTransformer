from __future__ import annotations

from typing import Any, Dict, Iterable, List

from psycopg2.extras import RealDictCursor

from timesheet_common import normalize_hours_list, normalize_spaces, normalize_tbn
from timesheet_db import db_cursor

# Сколько строк сервер отдаёт за один FETCH.
# Меньше — меньше пакетов в полёте, но больше round-trip'ов.
STREAM_CHUNK = 100

_SQL_ROWS = """
    SELECT
        r.id,
        r.fio,
        r.tbn,
        r.hours_raw,
        r.total_days,
        r.total_hours,
        r.night_hours,
        r.overtime_day,
        r.overtime_night
    FROM timesheet_rows r
    WHERE r.header_id = %s
    ORDER BY r.fio, r.tbn
"""

_SQL_HEADER_META = """
    SELECT
        h.id,
        COALESCE(h.object_id, '')  AS object_id,
        COALESCE(h.object_addr, '') AS object_addr,
        COALESCE(h.department, '') AS department,
        h.year,
        h.month,
        h.user_id,
        COALESCE(h.lock_level, 0) AS lock_level,
        h.locked_at,
        h.locked_by
    FROM public.timesheet_headers h
    WHERE h.id = %s
"""


def load_timesheet_header_meta(header_id: int) -> Optional[Dict[str, Any]]:
    """
    Читает только заголовок табеля: одна строка, ~200 байт ответа.
    Заменяет тяжёлый load_timesheet_full_by_header_id при открытии табеля.
    """
    with db_cursor(dict_rows=True) as (_conn, cur):
        cur.execute(_SQL_HEADER_META, (int(header_id),))
        row = cur.fetchone()

    if not row:
        return None

    return {
        "id": int(row["id"]),
        "object_id": row.get("object_id") or "",
        "object_addr": row.get("object_addr") or "",
        "department": row.get("department") or "",
        "year": int(row["year"]),
        "month": int(row["month"]),
        "user_id": int(row["user_id"]) if row.get("user_id") is not None else None,
        "lock_level": int(row.get("lock_level") or 0),
        "locked_at": row.get("locked_at"),
        "locked_by": row.get("locked_by"),
    }


def iter_timesheet_rows_stream(
    header_id: int,
    year: int,
    month: int,
    chunk: int = STREAM_CHUNK,
) -> Iterable[Dict[str, Any]]:
    """
    Отдаёт строки табеля порциями по `chunk` штук.

    Ключевое отличие от fetchall(): PostgreSQL не выстреливает весь
    результат одним потоком сегментов, а ждёт FETCH после каждой порции.
    """
    with db_cursor() as (conn, _cur):
        # named-курсор = DECLARE CURSOR на стороне сервера
        with conn.cursor(
            name=f"ts_stream_{int(header_id)}",
            cursor_factory=RealDictCursor,
        ) as srv:
            srv.itersize = max(1, int(chunk))
            srv.execute(_SQL_ROWS, (int(header_id),))

            for row in srv:
                hours = normalize_hours_list(row.get("hours_raw"), year, month)
                yield {
                    "fio": normalize_spaces(row.get("fio") or ""),
                    "tbn": normalize_tbn(row.get("tbn")),
                    "hours": hours,
                    "hours_raw": list(hours),
                    "total_days": row.get("total_days"),
                    "total_hours": float(row["total_hours"]) if row.get("total_hours") is not None else None,
                    "night_hours": float(row["night_hours"]) if row.get("night_hours") is not None else None,
                    "overtime_day": float(row["overtime_day"]) if row.get("overtime_day") is not None else None,
                    "overtime_night": float(row["overtime_night"]) if row.get("overtime_night") is not None else None,
                }

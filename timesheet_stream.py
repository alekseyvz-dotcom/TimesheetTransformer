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

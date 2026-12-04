from __future__ import annotations

import logging
import tempfile
import time
from datetime import date, datetime
from pathlib import Path
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

import tkinter as tk
import tkinter.messagebox as messagebox
from tkinter import filedialog, messagebox, ttk
from openpyxl import Workbook, load_workbook
from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
from openpyxl.worksheet.page import PageMargins
from openpyxl.utils import get_column_letter

from virtual_timesheet_grid import VirtualTimesheetGrid
from timesheet_stream import (
    load_timesheet_header_meta,
    load_timesheet_header_meta_by_id,
    iter_timesheet_rows_paged,
    get_timesheet_header_version,
    to_grid_row,
)

from timesheet_common import (
    MAX_HOURS_PER_DAY,
    TS_COLORS,
    best_fio_match_with_score,
    calc_row_totals,
    calc_rows_summary,
    compute_day_summary_from_events,
    deduplicate_timesheet_rows,
    ensure_current_month_date,
    find_suspicious_cells,
    format_hours_for_cell,
    format_summary_value,
    make_row_key,
    month_days,
    month_name_ru,
    normalize_hours_list,
    normalize_row_record,
    normalize_spaces,
    normalize_tbn,
    parse_timesheet_cell,
    parse_hours_value,
    read_valday_events_from_xlsx,
    compute_valday_day_summary,
    normalize_skud_employee_id,
    safe_filename,
    validate_rows_before_save,
)
from timesheet_db import (
    db_cursor,
    find_duplicate_employees_for_timesheet,
    find_employee_day_conflicts,
    find_fired_employees_in_timesheet,
    find_timesheet_header_id,
    load_all_timesheet_headers,
    load_brigadier_assignments_for_department,
    load_brigadier_names_for_department,
    load_brigadiers_map_for_header,
    load_employees_from_db,
    load_objects_short_for_timesheet,
    load_timesheet_full_by_header_id,
    load_timesheet_rows_by_header_id,
    load_timesheet_rows_with_schedule_by_header_id,
    load_timesheet_rows_for_copy_from_db,
    load_timesheet_rows_from_db,
    load_user_timesheet_headers,
    replace_timesheet_rows,
    set_db_pool,
    upsert_timesheet_header,
    update_timesheet_header_by_id,
    load_user_all_timesheet_headers,
    load_all_combined_timesheet_headers,
    load_trip_timesheet_rows_by_header_id,
    load_trip_timesheet_rows_with_schedule_by_header_id,
    load_timesheet_users_for_registry_combined,
    get_timesheet_lock_level,
    set_timesheet_lock,
    unlock_timesheet,
)
from timesheet_dialogs import (
    AutoCompleteCombobox,
    BatchAddDialog,
    CopyFromDialog,
    HoursFillDialog,
    SelectDateDialog,
    SelectEmployeesDialog,
    SelectObjectIdDialog,
    SkudMappingReviewDialog,
    SuspiciousHoursWarningDialog,
    TimeForSelectedDialog,
)

logger = logging.getLogger(__name__)

try:
    from settings_manager import (
        get_output_dir_from_config,
        get_selected_department_from_config,
        set_selected_department_in_config,
    )
except Exception:
    get_output_dir_from_config = None
    get_selected_department_from_config = None
    set_selected_department_in_config = None

try:
    from work_schedules_manager import get_schedule_days_map
except Exception:
    get_schedule_days_map = None

try:
    from trip_timesheet_page import TripTimesheetPage
except Exception:
    TripTimesheetPage = None

# Приводим цвета модуля к новой светлой оболочке
TS_COLORS = dict(TS_COLORS)
TS_COLORS["bg"] = "#edf1f5"
TS_COLORS["panel"] = "#f7f9fb"
TS_COLORS["accent_light"] = "#eef3f8"
TS_COLORS.setdefault("border", "#c9d3df")
TS_COLORS.setdefault("accent", "#2f74c0")
TS_COLORS.setdefault("warning", "#c97a20")
TS_COLORS.setdefault("btn_save_bg", "#2f74c0")
TS_COLORS.setdefault("btn_save_fg", "#ffffff")

        # Сколько строк дорисовывать за один тик событийного цикла.
_STREAM_ROWS_PER_TICK = 20
_STREAM_VERSION_CHECK_S = 1.5


def _set_timesheet_tab_title(app_ref, key: str, header: Dict[str, Any]):
    """
    Обновляет заголовок вкладки после открытия конкретного табеля.
    """
    try:
        year = int(header.get("year") or 0)
        month = int(header.get("month") or 0)
        month_ru = month_name_ru(month) if 1 <= month <= 12 else str(month or "")
        
        # Убрали normalize_spaces, чтобы не искажать пробелы
        oid = str(header.get("object_id") or "").strip()
        addr = str(header.get("object_addr") or "").strip()
        dep = normalize_spaces(header.get("department") or "")

        if oid and addr:
            title = f"[{oid}] {month_ru} {year}"
        elif addr:
            title = f"{month_ru} {year}"
        else:
            title = f"Табель {month_ru} {year}"

        if dep:
            title = f"{title} · {dep}"

        if hasattr(app_ref, "_tab_titles"):
            app_ref._tab_titles[key] = title

        frame = getattr(app_ref, "_tab_frames", {}).get(key)
        notebook = getattr(app_ref, "notebook", None)
        if frame is not None and notebook is not None:
            notebook.tab(frame, text=title)
    except Exception:
        logger.exception("Не удалось обновить заголовок вкладки табеля")

PRINT_TITLE_FILL = PatternFill("solid", fgColor="DCE6F1")
PRINT_META_FILL = PatternFill("solid", fgColor="EAF2F8")
PRINT_HEADER_FILL = PatternFill("solid", fgColor="D9EAF7")
PRINT_TOTAL_FILL = PatternFill("solid", fgColor="E2F0D9")

THIN_BLACK = Side(style="thin", color="000000")
MEDIUM_BLACK = Side(style="medium", color="000000")

BORDER_THIN = Border(left=THIN_BLACK, right=THIN_BLACK, top=THIN_BLACK, bottom=THIN_BLACK)
BORDER_EMPTY = Border()

def _set_trip_timesheet_tab_title(app_ref, key: str, header: Dict[str, Any]):
    try:
        year = int(header.get("year") or 0)
        month = int(header.get("month") or 0)
        month_ru = month_name_ru(month) if 1 <= month <= 12 else str(month or "")

        oid = str(header.get("object_id") or "").strip()
        addr = str(header.get("object_addr") or "").strip()

        if oid:
            title = f"Командировочный [{oid}] {month_ru} {year}"
        elif addr:
            title = f"Командировочный {month_ru} {year}"
        else:
            title = f"Командировочный табель {month_ru} {year}"

        if hasattr(app_ref, "_tab_titles"):
            app_ref._tab_titles[key] = title

        frame = getattr(app_ref, "_tab_frames", {}).get(key)
        notebook = getattr(app_ref, "notebook", None)
        if frame is not None and notebook is not None:
            notebook.tab(frame, text=title)
    except Exception:
        logger.exception("Не удалось обновить заголовок вкладки командировочного табеля")

def _load_timesheet_users_for_registry() -> List[Tuple[int, str]]:
    return load_timesheet_users_for_registry_combined()

def _excel_safe_value(value: Any) -> Any:
    return "" if value is None else value


def _apply_print_style(
    cell,
    *,
    bold: bool = False,
    size: int = 9,
    h: str = "center",
    v: str = "center",
    wrap: bool = True,
    border: Border = BORDER_THIN,
    fill=None,
):
    cell.font = Font(name="Segoe UI", size=size, bold=bold)
    cell.alignment = Alignment(horizontal=h, vertical=v, wrap_text=wrap)
    cell.border = border
    if fill is not None:
        cell.fill = fill


def _set_range_fill_and_border(ws, row1: int, col1: int, row2: int, col2: int, *, fill=None, bold: bool = False):
    for r in range(row1, row2 + 1):
        for c in range(col1, col2 + 1):
            cell = ws.cell(r, c)
            _apply_print_style(cell, bold=bold, fill=fill)


def _set_outer_medium_border(ws, row1: int, col1: int, row2: int, col2: int):
    for r in range(row1, row2 + 1):
        for c in range(col1, col2 + 1):
            cell = ws.cell(r, c)
            cell.border = Border(
                left=MEDIUM_BLACK if c == col1 else cell.border.left,
                right=MEDIUM_BLACK if c == col2 else cell.border.right,
                top=MEDIUM_BLACK if r == row1 else cell.border.top,
                bottom=MEDIUM_BLACK if r == row2 else cell.border.bottom,
            )


def _setup_print_sheet_params(ws, *, last_col_letter: str, last_row: int, title_rows: str = "$1:$7"):
    ws.page_setup.orientation = "landscape"
    ws.page_setup.paperSize = ws.PAPERSIZE_A4
    ws.page_setup.fitToWidth = 1
    ws.page_setup.fitToHeight = 0

    ws.page_margins = PageMargins(
        left=0.25,
        right=0.25,
        top=0.4,
        bottom=0.45,
        header=0.2,
        footer=0.2,
    )

    ws.sheet_view.showGridLines = False
    ws.freeze_panes = "E8"
    ws.print_title_rows = title_rows
    ws.print_area = f"A1:{last_col_letter}{last_row}"

    ws.oddHeader.center.text = "&\"Segoe UI,Bold\"&12 Табель учета рабочего времени"
    ws.oddFooter.left.text = "&\"Segoe UI\"&8 Сформировано автоматически"
    ws.oddFooter.center.text = "&\"Segoe UI\"&8 Страница &[Page] из &N"
    ws.oddFooter.right.text = f"&\"Segoe UI\"&8 {datetime.now().strftime('%d.%m.%Y %H:%M')}"


def build_printable_timesheet_sheet(
    ws,
    *,
    year: int,
    month: int,
    object_addr: str,
    object_id: str,
    department: str,
    rows: list[dict[str, Any]],
    brig_map: dict[str, str] | None = None,
    prepared_by: str = "",
):
    brig_map = brig_map or {}

    month_ru = month_name_ru(month) if 1 <= month <= 12 else str(month)
    days_in_month = month_days(year, month)

    fixed_headers = ["№", "ФИО", "Таб. №", "Бригадир"]
    day_headers = [str(i) for i in range(1, days_in_month + 1)]
    total_headers = ["Дни", "Часы", "Ночные", "Пер. день", "Пер. ночь"]
    headers = fixed_headers + day_headers + total_headers

    total_cols = len(headers)
    last_col_letter = get_column_letter(total_cols)

    # --- Заголовок документа ---
    ws.merge_cells(start_row=1, start_column=1, end_row=1, end_column=total_cols)
    c = ws["A1"]
    c.value = "ТАБЕЛЬ УЧЕТА РАБОЧЕГО ВРЕМЕНИ"
    _apply_print_style(c, bold=True, size=16, h="center", border=BORDER_EMPTY, fill=PRINT_TITLE_FILL)
    
    ws.merge_cells(start_row=2, start_column=1, end_row=2, end_column=total_cols)
    c = ws["A2"]
    c.value = f"за {month_ru} {year} г."
    _apply_print_style(c, bold=True, size=13, h="center", border=BORDER_EMPTY)

    meta_split = min(12, total_cols)
    right_meta_start = meta_split + 1

    ws.merge_cells(start_row=3, start_column=1, end_row=3, end_column=meta_split)
    c = ws["A3"]
    c.value = f"Объект: {object_addr or '-'}"
    _apply_print_style(c, bold=True, size=12, h="left", fill=PRINT_META_FILL)
    
    if right_meta_start <= total_cols:
        ws.merge_cells(start_row=3, start_column=right_meta_start, end_row=3, end_column=total_cols)
        c = ws.cell(3, right_meta_start)
        c.value = f"ID объекта: {object_id or '-'}"
        _apply_print_style(c, bold=True, size=12, h="left", fill=PRINT_META_FILL)
    
    ws.merge_cells(start_row=4, start_column=1, end_row=4, end_column=meta_split)
    c = ws["A4"]
    c.value = f"Подразделение: {department or '-'}"
    _apply_print_style(c, bold=True, size=12, h="left", fill=PRINT_META_FILL)
    
    if right_meta_start <= total_cols:
        ws.merge_cells(start_row=4, start_column=right_meta_start, end_row=4, end_column=total_cols)
        c = ws.cell(4, right_meta_start)
        c.value = f"Дата формирования: {datetime.now().strftime('%d.%m.%Y %H:%M')}"
        _apply_print_style(c, h="left", size=12, fill=PRINT_META_FILL)
    
    ws.merge_cells(start_row=5, start_column=1, end_row=5, end_column=total_cols)
    c = ws["A5"]
    c.value = "Условные обозначения в ячейках дней: часы или буквенные коды отсутствий/режимов работы."
    _apply_print_style(c, size=10, h="left", border=BORDER_EMPTY)
    
    # --- Размеры строк ---
    ws.row_dimensions[1].height = 28
    ws.row_dimensions[2].height = 22
    ws.row_dimensions[3].height = 24
    ws.row_dimensions[4].height = 24
    ws.row_dimensions[5].height = 20

    # --- Заголовок таблицы ---
    header_row = 7
    for col_idx, title in enumerate(headers, start=1):
        cell = ws.cell(header_row, col_idx, title)
        _apply_print_style(cell, bold=True, size=11, fill=PRINT_HEADER_FILL)

    ws.row_dimensions[header_row].height = 30

    # --- Ширины колонок ---
    ws.column_dimensions["A"].width = 5
    ws.column_dimensions["B"].width = 32
    ws.column_dimensions["C"].width = 12
    ws.column_dimensions["D"].width = 24

    first_day_col = 5
    last_day_col = first_day_col + days_in_month - 1
    for col_idx in range(first_day_col, last_day_col + 1):
        ws.column_dimensions[get_column_letter(col_idx)].width = 4.2

    totals_start_col = last_day_col + 1
    ws.column_dimensions[get_column_letter(totals_start_col)].width = 8
    ws.column_dimensions[get_column_letter(totals_start_col + 1)].width = 10
    ws.column_dimensions[get_column_letter(totals_start_col + 2)].width = 10
    ws.column_dimensions[get_column_letter(totals_start_col + 3)].width = 11
    ws.column_dimensions[get_column_letter(totals_start_col + 4)].width = 11

    # --- Данные ---
    current_row = header_row + 1

    normalized_rows: list[dict[str, Any]] = []
    for rec in rows:
        norm = normalize_row_record(rec, year, month)
        norm["hours"] = normalize_hours_list(norm.get("hours"), year, month)
        norm["_totals"] = norm.get("_totals") or calc_row_totals(norm["hours"], year, month)
        normalized_rows.append(norm)

    for idx, rec in enumerate(normalized_rows, start=1):
        fio = normalize_spaces(rec.get("fio") or "")
        tbn = normalize_tbn(rec.get("tbn"))
        hours = rec.get("hours") or []
        totals = rec.get("_totals") or {}
        brig_fio = brig_map.get(tbn, "") if tbn else ""

        row_values = [
            idx,
            fio,
            tbn,
            brig_fio,
            *[_excel_safe_value(v) for v in hours[:days_in_month]],
            _excel_safe_value(format_summary_value(totals.get("days"))),
            _excel_safe_value(format_summary_value(totals.get("hours"))),
            _excel_safe_value(format_summary_value(totals.get("night_hours"))),
            _excel_safe_value(format_summary_value(totals.get("ot_day"))),
            _excel_safe_value(format_summary_value(totals.get("ot_night"))),
        ]

        for col_idx, value in enumerate(row_values, start=1):
            cell = ws.cell(current_row, col_idx, value)
        
            if col_idx == 2:
                _apply_print_style(cell, h="left", size=11)
                cell.alignment = Alignment(
                    horizontal="left",
                    vertical="center",
                    wrap_text=True,
                )
        
            elif col_idx == 3:
                _apply_print_style(cell, h="center", size=11)
                cell.alignment = Alignment(
                    horizontal="center",
                    vertical="center",
                    wrap_text=True,
                )
        
            elif col_idx == 4:
                _apply_print_style(cell, h="left", size=11)
                cell.alignment = Alignment(
                    horizontal="left",
                    vertical="center",
                    wrap_text=True,
                )
        
            else:
                _apply_print_style(cell, h="center", size=11)
        
        ws.row_dimensions[current_row].height = 40
        current_row += 1

    # --- Итого ---
    summary = calc_rows_summary(normalized_rows, year, month)

    ws.merge_cells(start_row=current_row, start_column=1, end_row=current_row, end_column=4)
    total_cell = ws.cell(current_row, 1)
    total_cell.value = "ИТОГО"
    _apply_print_style(total_cell, bold=True, size=11, fill=PRINT_TOTAL_FILL)

    for col_idx in range(5, totals_start_col):
        cell = ws.cell(current_row, col_idx, "")
        _apply_print_style(cell, bold=True, size=11, fill=PRINT_TOTAL_FILL)

    summary_values = [
        format_summary_value(summary.get("days")),
        format_summary_value(summary.get("hours")),
        format_summary_value(summary.get("night_hours")),
        format_summary_value(summary.get("ot_day")),
        format_summary_value(summary.get("ot_night")),
    ]
    for offset, value in enumerate(summary_values):
        cell = ws.cell(current_row, totals_start_col + offset, value)
        _apply_print_style(cell, bold=True, size=11, fill=PRINT_TOTAL_FILL)

    table_last_row = current_row

    # --- Рамка таблицы ---
    _set_outer_medium_border(ws, header_row, 1, table_last_row, total_cols)

    # --- Подписи ---
    sign_row = table_last_row + 3
    
    signature_lines = [
        "Составил: _________________________________    Должность __________________ Подпись: __________________",
        "Руководитель структурного подразделения: _________________________________    Должность __________________ Подпись: __________________",
        "Проверил: _________________________________    Должность _____________________________ Подпись: __________________",
    ]
    
    for offset, text in enumerate(signature_lines):
        row_idx = sign_row + offset
    
        ws.merge_cells(
            start_row=row_idx,
            start_column=1,
            end_row=row_idx,
            end_column=total_cols,
        )
    
        c = ws.cell(row_idx, 1)
        c.value = text
        _apply_print_style(c, h="left", size=11, border=BORDER_EMPTY)
    
        ws.row_dimensions[row_idx].height = 22
    
    # --- Параметры печати ---
    _setup_print_sheet_params(
        ws,
        last_col_letter=last_col_letter,
        last_row=sign_row + 2,
        title_rows="$1:$7",
    )

# ============================================================
# Основная страница табеля
# ============================================================

class TimesheetPage(tk.Frame):
    COLPX = {"fio": 220, "tbn": 100, "day": 36, "days": 52, "hours": 58, "ot_day": 58, "ot_night": 58, "del": 66}
    MIN_FIO_PX = 140
    MAX_FIO_PX = 280

    def __init__(
        self,
        master,
        app_ref,
        init_object_id: Optional[str] = None,
        init_object_addr: Optional[str] = None,
        init_department: Optional[str] = None,
        init_year: Optional[int] = None,
        init_month: Optional[int] = None,
        read_only: bool = False,
        owner_user_id: Optional[int] = None,
        init_header_id: Optional[int] = None,
    ):
        super().__init__(master, bg=TS_COLORS["bg"])

        self.app_ref = app_ref
        self.read_only = bool(read_only)
        self.owner_user_id = owner_user_id
        self._active_header_id: Optional[int] = (
            int(init_header_id) if init_header_id else None
        )
        
        self._forced_read_only = bool(read_only)
    
        self.lock_level = 0
        self.locked_at = None
        self.locked_by = None
        
        self._locked_hours_snapshot: dict[str, tuple[Any, ...]] = {}

        self._edit_widgets: list[Any] = []
        
        self._init_object_id = normalize_spaces(init_object_id or "")
        self._init_object_addr = normalize_spaces(init_object_addr or "")
        self._init_department = normalize_spaces(init_department or "")
        self._init_year = init_year
        self._init_month = init_month

        self._initializing = True
        self._suppress_object_id_dialog = False
        self._suppress_events = False

        self._dirty = False
        self._loaded_context: dict[str, Any] = {}

        self._auto_save_job = None
        self._auto_save_delay_ms = 20000
        self._saving = False
        self._save_queued = False

        self._load_iter = None
        self._load_header_id = None
        self._load_total = 0
        self._load_done = 0
        self._load_version = None
        self._load_key = None
        self._load_buffer = []
        self._load_token = 0
        self._loading = False
        self._version_checked_at = 0.0
        self._reload_attempts = 0
        self._load_progress_text = ""
      
        self._fit_job = None
        self._filter_job = None

        self._schedule_progress_win: Optional[tk.Toplevel] = None
        self._schedule_progress_label: Optional[tk.Label] = None
        self._schedule_progressbar: Optional[ttk.Progressbar] = None

        self.out_dir = self._resolve_output_dir()
        self.out_dir.mkdir(parents=True, exist_ok=True)

        self.employees: List[Tuple[str, str, str, str, str]] = []
        self.objects_full: List[Tuple[str, str, str]] = []

        self.emp_names: List[str] = []
        self.departments: List[str] = ["Все"]
        self.address_options: List[str] = []

        self._fio_to_employees: dict[str, list[tuple[str, str, str, str, str]]] = {}
        self._employee_display_to_data: dict[str, tuple[str, str, str, str, str]] = {}
        self.allowed_fio_names: set[str] = set()

        self.model_rows_all: List[Dict[str, Any]] = []
        self.model_rows: List[Dict[str, Any]] = []
        self._selected_row_keys: set[str] = set()

        self.var_filter = tk.StringVar()
        self.var_brigadier = tk.StringVar(value="Все")
        self.var_show_schedule = tk.BooleanVar(value=False)
        self._brig_assign: dict[str, str | None] = {}
        self._brig_names: dict[str, str] = {}

        self._schedule_map_cache: dict[tuple[str, int, int], dict[int, dict[str, Any]]] = {}
        self._employment_period_cache: dict[str, dict[str, Any]] = {}

        self._load_spr_data_from_db()
        self._build_ui()
        self._init_ts_values()

        self.bind("<Configure>", self._on_window_configure)
        self.after(150, self._auto_fit_columns)

    # --------------------------------------------------------
    # Lifecycle
    # --------------------------------------------------------

    def destroy(self):
        self._stop_load_stream()
        for attr in ("_auto_save_job", "_fit_job", "_filter_job"):
            job = getattr(self, attr, None)
            if job is not None:
                try:
                    self.after_cancel(job)
                except Exception:
                    pass
                setattr(self, attr, None)
        super().destroy()

    def _resolve_output_dir(self) -> Path:
        try:
            if get_output_dir_from_config:
                value = get_output_dir_from_config()
                if value:
                    return Path(value)
        except Exception:
            logger.exception("Не удалось получить каталог output из конфигурации")
        return Path("./output")

    # --------------------------------------------------------
    # Helpers
    # --------------------------------------------------------

    def _current_user(self) -> dict[str, Any]:
        return getattr(self.app_ref, "current_user", None) or {}
    
    
    def _is_admin(self) -> bool:
        role = str(self._current_user().get("role") or "").strip().lower()
        return role in {"admin", "administrator", "администратор"}
    
    
    def _can_edit_locked_timesheet(self) -> bool:
        return self._is_admin()
    
    
    def _actual_current_user_id(self) -> Optional[int]:
        """
        Возвращает именно текущего вошедшего пользователя.
    
        Не использует owner_user_id, потому что закрывать табель должен
        текущий пользователь, а не владелец открытого табеля.
        """
        try:
            user = self._current_user()
            user_id = user.get("id")
            return int(user_id) if user_id else None
        except Exception:
            return None
    
    
    def _is_day_locked(self, day_index: int) -> bool:
        """
        day_index начинается с нуля:
        0 — первое число месяца, 14 — пятнадцатое число.
        """
    
        if self._can_edit_locked_timesheet():
            return False
    
        if self._forced_read_only:
            return True
    
        if self.lock_level == 1:
            return 0 <= day_index < 15
    
        if self.lock_level == 2:
            return True
    
        return False
    
    
    def _is_cell_editable(self, row_index: int, day_index: int) -> bool:
        if self._loading:
            return False 
            
        if self._can_edit_locked_timesheet():
            return True
    
        if self._forced_read_only or self.read_only:
            return False
    
        return not self._is_day_locked(day_index)
    
    
    def _set_grid_read_only(self, value: bool):
        value = bool(value)
    
        try:
            if hasattr(self.grid, "set_read_only"):
                self.grid.set_read_only(value)
            else:
                self.grid.read_only = value
    
                if value and hasattr(self.grid, "close_editor"):
                    self.grid.close_editor(commit=False)
        except Exception:
            logger.exception("Не удалось изменить режим read_only грида")
    
    
    def _disable_editing_toolbar(self):
        for widget in getattr(self, "_edit_widgets", []):
            try:
                widget.configure(state="disabled")
            except Exception:
                pass
    
        try:
            self._btn_save_ref.configure(state="disabled")
        except Exception:
            pass
    
        try:
            self._btn_lock_ref.configure(state="disabled")
        except Exception:
            pass
    
    
    def _enable_editing_toolbar(self):
        for widget in getattr(self, "_edit_widgets", []):
            try:
                widget.configure(state="normal")
            except Exception:
                pass
    
        try:
            self._btn_save_ref.configure(state="normal")
        except Exception:
            pass
    
        try:
            self._btn_lock_ref.configure(state="normal")
        except Exception:
            pass
    
    
    def _apply_lock_state(self):
        """
        Применяет блокировку к гриду и кнопкам.
        """
    
        if self._can_edit_locked_timesheet():
            self.read_only = False
            self._set_grid_read_only(False)
            self._enable_editing_toolbar()
    
            if self.lock_level == 2:
                text = "Табель закрыт полностью · администратору редактирование доступно"
            elif self.lock_level == 1:
                text = "Закрыты дни 1–15 · администратору редактирование доступно"
            else:
                text = "Администратор: редактирование доступно"
    
            self._set_status_text(text, fg="#bbdefb")
            return
    
        if self._forced_read_only:
            self.read_only = True
            self._set_grid_read_only(True)
            self._disable_editing_toolbar()
    
            self._set_status_text(
                "Режим просмотра — изменения недоступны",
                fg="#ffccbc",
            )
            return
    
        if self.lock_level == 2:
            self.read_only = True
            self._set_grid_read_only(True)
            self._disable_editing_toolbar()
    
            self._set_status_text(
                "Табель полностью закрыт для редактирования",
                fg="#ffccbc",
            )
            return
    
        if self.lock_level == 1:
            self.read_only = False
            self._set_grid_read_only(False)
            self._enable_editing_toolbar()
    
            self._set_status_text(
                "Закрыта первая половина месяца: дни 1–15",
                fg="#ffe082",
            )
            return
    
        self.read_only = False
        self._set_grid_read_only(False)
        self._enable_editing_toolbar()
    
        self._set_status_text(
            "Табель открыт",
            fg="#bbdefb",
        )

    def _update_selected_count(self):
        try:
            count = len(self._selected_row_keys)
            self.lbl_selected_count.config(text=f"Выбрано строк: {count}")
        except Exception:
            pass
    
    def _safe_current_user_id(self) -> Optional[int]:
        if self.owner_user_id:
            return int(self.owner_user_id)
        try:
            user = getattr(self.app_ref, "current_user", None) or {}
            uid = user.get("id")
            return int(uid) if uid else None
        except Exception:
            return None

    def _safe_get_year(self) -> int:
        try:
            year = int(self.spn_year.get())
            if 2000 <= year <= 2100:
                return year
        except Exception:
            pass
        return datetime.now().year

    def get_year_month(self) -> Tuple[int, int]:
        year = self._safe_get_year()
        month = self.cmb_month.current() + 1
        if not (1 <= month <= 12):
            month = datetime.now().month
        return year, month

    def _capture_current_context(self) -> dict[str, Any]:
        year, month = self.get_year_month()
        return {
            "department": normalize_spaces(self.cmb_department.get() or ""),
            "year": year,
            "month": month,
            "object_addr": self.cmb_address.get().strip(),
            "object_id": self.cmb_object_id.get().strip(),
            "header_id": self._active_header_id,
        }

    def _restore_controls_to_loaded_context(self):
        if not self._loaded_context:
            return

        self._suppress_events = True
        try:
            dep = self._loaded_context.get("department", "")
            year = int(self._loaded_context.get("year") or datetime.now().year)
            month = int(self._loaded_context.get("month") or datetime.now().month)
            addr = self._loaded_context.get("object_addr", "") or ""
            oid = self._loaded_context.get("object_id", "") or ""

            self._ensure_department_option(dep)
            self.cmb_department.set(dep or "Все")

            self.spn_year.delete(0, "end")
            self.spn_year.insert(0, str(year))

            if 1 <= month <= 12:
                self.cmb_month.current(month - 1)

            self._ensure_address_option(addr)
            self.cmb_address.set(addr)
            self._sync_object_id_values_silent()

            if oid:
                values = list(self.cmb_object_id.cget("values") or [])
                if oid not in values:
                    values.append(oid)
                    self.cmb_object_id.config(values=values)
                self.cmb_object_id.set(oid)
            else:
                self.cmb_object_id.set("")
        finally:
            self._suppress_events = False

    def _set_status_text(self, text: str, fg: str = "#bbdefb"):
        try:
            self.lbl_auto_save.config(text=text, fg=fg)
        except Exception:
            pass

    def _show_schedule_progress(self, text: str = "Анализируются данные...", maximum: int = 100):
        self._close_schedule_progress()

        win = tk.Toplevel(self)
        win.title("Подождите")
        win.transient(self.winfo_toplevel())
        win.resizable(False, False)
        win.protocol("WM_DELETE_WINDOW", lambda: None)

        frame = tk.Frame(win, bg="#ffffff", padx=18, pady=16)
        frame.pack(fill="both", expand=True)

        lbl = tk.Label(
            frame,
            text=text,
            font=("Segoe UI", 10, "bold"),
            bg="#ffffff",
            fg="#1f2937",
        )
        lbl.pack(anchor="w", pady=(0, 10))

        sub = tk.Label(
            frame,
            text="Выполняется обработка графиков сотрудников...",
            font=("Segoe UI", 9),
            bg="#ffffff",
            fg="#6b7280",
        )
        sub.pack(anchor="w", pady=(0, 10))

        pb = ttk.Progressbar(
            frame,
            orient="horizontal",
            mode="determinate",
            maximum=max(1, int(maximum)),
            length=360,
        )
        pb.pack(fill="x")

        info = tk.Label(
            frame,
            text="0%",
            font=("Segoe UI", 8),
            bg="#ffffff",
            fg="#6b7280",
        )
        info.pack(anchor="e", pady=(8, 0))

        self._schedule_progress_win = win
        self._schedule_progress_label = info
        self._schedule_progressbar = pb

        win.update_idletasks()

        try:
            parent = self.winfo_toplevel()
            px = parent.winfo_rootx()
            py = parent.winfo_rooty()
            pw = parent.winfo_width()
            ph = parent.winfo_height()
            ww = win.winfo_width()
            wh = win.winfo_height()
            x = px + max(0, (pw - ww) // 2)
            y = py + max(0, (ph - wh) // 2)
            win.geometry(f"+{x}+{y}")
        except Exception:
            pass

        win.update()

    def _update_schedule_progress(self, value: int, maximum: int, text: Optional[str] = None):
        try:
            if self._schedule_progressbar is not None:
                self._schedule_progressbar.configure(maximum=max(1, int(maximum)))
                self._schedule_progressbar["value"] = max(0, min(int(value), int(maximum)))

            if self._schedule_progress_label is not None:
                pct = int((value / maximum) * 100) if maximum else 0
                suffix = f"{value}/{maximum} ({pct}%)"
                if text:
                    self._schedule_progress_label.config(text=f"{text} — {suffix}")
                else:
                    self._schedule_progress_label.config(text=suffix)

            if self._schedule_progress_win is not None:
                self._schedule_progress_win.update_idletasks()
        except Exception:
            pass

    def _close_schedule_progress(self):
        try:
            if self._schedule_progress_win is not None:
                try:
                    self._schedule_progress_win.grab_release()
                except Exception:
                    pass
                self._schedule_progress_win.destroy()
        except Exception:
            pass

        self._schedule_progress_win = None
        self._schedule_progress_label = None
        self._schedule_progressbar = None

    def _mark_dirty(self):
        if self.read_only:
            return
        self._dirty = True
        self._set_status_text("Есть несохранённые изменения", fg="#ffe082")

    def _mark_saved(self, auto: bool):
        self._dirty = False
        now = datetime.now().strftime("%d.%m.%Y %H:%M:%S")
        if auto:
            self._set_status_text(f"Последнее авто‑сохранение: {now}", fg="#bbdefb")
        else:
            self._set_status_text(f"Сохранено: {now}", fg="#bbdefb")

    def _mark_save_error(self, text: str):
        self._set_status_text(text, fg="#ffccbc")

    def _confirm_leave_with_unsaved(self) -> bool:
        if self.read_only or not self._dirty:
            return True

        answer = messagebox.askyesnocancel(
            "Несохранённые изменения",
            "Есть несохранённые изменения.\n\nСохранить перед переключением?",
            parent=self,
        )
        if answer is None:
            return False

        if answer is True:
            return self._save_all_internal(show_messages=True, is_auto=False)

        return True

    def _resolve_employee_display(self, fio: str, tbn: str) -> str:
        fio = normalize_spaces(fio)
        tbn = normalize_tbn(tbn)
        return f"{fio} [{tbn}]" if tbn else fio

    def _find_unique_employee_by_fio(
        self,
        fio: str,
        department: Optional[str] = None,
    ) -> Optional[Tuple[str, str, str, str, str]]:
        fio_norm = normalize_spaces(fio)
        dep_norm = normalize_spaces(department or "")
        matches = []

        for emp in self.employees:
            emp_fio, emp_tbn, emp_pos, emp_dep, emp_schedule = emp
            if normalize_spaces(emp_fio) != fio_norm:
                continue
            if dep_norm and dep_norm != "Все" and normalize_spaces(emp_dep) != dep_norm:
                continue
            matches.append(emp)

        return matches[0] if len(matches) == 1 else None

    def _find_unique_row_by_fio(self, fio: str) -> Optional[Dict[str, Any]]:
        fio_norm = normalize_spaces(fio)
        matches = [row for row in self.model_rows_all if normalize_spaces(row.get("fio") or "") == fio_norm]
        return matches[0] if len(matches) == 1 else None

    def _get_employee_work_schedule(self, fio: str, tbn: str) -> str:
        fio_norm = normalize_spaces(fio)
        tbn_norm = normalize_tbn(tbn)

        # 1. Сначала ищем по табельному номеру — это самый надежный вариант
        if tbn_norm:
            for emp_fio, emp_tbn, _emp_pos, _emp_dep, emp_schedule in self.employees:
                if normalize_tbn(emp_tbn) == tbn_norm:
                    return normalize_spaces(emp_schedule or "")

        # 2. Если табельного нет — ищем по ФИО
        matches = []
        for emp_fio, emp_tbn, _emp_pos, _emp_dep, emp_schedule in self.employees:
            if normalize_spaces(emp_fio) == fio_norm:
                matches.append(normalize_spaces(emp_schedule or ""))

        if len(matches) == 1:
            return matches[0]

        return ""

    def _clear_schedule_cache(self):
        self._schedule_map_cache.clear()

    def _build_schedule_days_map_for_row(self, rec: Dict[str, Any], year: int, month: int) -> Dict[int, Dict[str, Any]]:
        if not callable(get_schedule_days_map):
            return {}

        schedule_name = normalize_spaces(rec.get("work_schedule") or "")
        if not schedule_name:
            return {}

        cache_key = (schedule_name, int(year), int(month))

        if cache_key in self._schedule_map_cache:
            cached = self._schedule_map_cache.get(cache_key)
            return cached if isinstance(cached, dict) else {}

        try:
            result = get_schedule_days_map(schedule_name, year, month)
            if not isinstance(result, dict):
                result = {}

            # Кэшируем только после успешной загрузки
            self._schedule_map_cache[cache_key] = result
            return result
        except Exception:
            logger.exception(
                "Не удалось загрузить карту графика для сотрудника %s (%s), график=%r, %s-%s",
                rec.get("fio", ""),
                rec.get("tbn", ""),
                schedule_name,
                year,
                month,
            )
            return {}

    def _apply_schedule_maps_to_rows(self, rows: List[Dict[str, Any]]):
        year, month = self.get_year_month()
        enabled = bool(self.var_show_schedule.get())

        for rec in rows:
            if enabled:
                rec["schedule_days_map"] = self._build_schedule_days_map_for_row(rec, year, month)
            else:
                rec["schedule_days_map"] = {}

    def _apply_schedule_maps_to_rows_batched(
        self,
        rows: List[Dict[str, Any]],
        on_done: Optional[Callable[[], None]] = None,
        batch_size: int = 25,
    ):
        year, month = self.get_year_month()
        enabled = bool(self.var_show_schedule.get())
        total = len(rows)

        if total == 0:
            if callable(on_done):
                on_done()
            return

        self._show_schedule_progress("Анализируются данные...", maximum=total)
        self.update_idletasks()

        state = {"index": 0}

        def process_batch():
            start = state["index"]
            end = min(start + max(1, int(batch_size)), total)

            for i in range(start, end):
                rec = rows[i]
                if enabled:
                    rec["schedule_days_map"] = self._build_schedule_days_map_for_row(rec, year, month)
                else:
                    rec["schedule_days_map"] = {}

            state["index"] = end
            self._update_schedule_progress(end, total, text="Анализируются данные")

            if end < total:
                self.after(1, process_batch)
                return

            self._close_schedule_progress()
            if callable(on_done):
                on_done()

    def _on_toggle_schedule_highlight(self):
        enabled = bool(self.var_show_schedule.get())

        try:
            if hasattr(self, "grid"):
                self.grid.set_schedule_highlight_enabled(enabled)
        except Exception:
            logger.exception("Не удалось переключить режим подсветки графиков в гриде")

        try:
            self._apply_schedule_maps_to_rows_batched(
                self.model_rows_all,
                on_done=self._apply_filter,
            )
            
        except Exception:
            logger.exception("Ошибка применения карт графиков")

    def _grid_selected(self) -> set[int]:
        if hasattr(self, "grid"):
            try:
                return self.grid.get_selected_indices()
            except Exception:
                return set()
        return set()

    def _grid_refresh(self, rows_changed: bool = False):
        if not hasattr(self, "grid"):
            return
        try:
            if rows_changed:
                self.grid.set_rows(self.model_rows)
            else:
                self.grid.refresh()
        except Exception:
            logger.exception("Ошибка обновления грида")

    def _schedule_auto_save(self):
        if self.read_only:
            return

        if self._saving:
            self._save_queued = True
            return
    
        if self._auto_save_job is not None:
            try:
                self.after_cancel(self._auto_save_job)
            except Exception:
                pass
            self._auto_save_job = None
    
        self._auto_save_job = self.after(
            self._auto_save_delay_ms,
            self._auto_save_callback,
        )

    def _auto_save_callback(self):
        self._auto_save_job = None
    
        if self._saving:
            self._save_queued = True
            return
    
        self._save_all_internal(
            show_messages=False,
            is_auto=True,
        )

    def _row_key(self, rec: Dict[str, Any]) -> str:
        return make_row_key(rec.get("fio", ""), rec.get("tbn", ""))
    
    def _remember_grid_selection(self):
        """
        Запоминает выделение текущих видимых строк в self._selected_row_keys
        через устойчивые ключи (ФИО + таб.№).
        """
        if not hasattr(self, "grid"):
            return
    
        try:
            selected = self.grid.get_selected_indices()
        except Exception:
            selected = set()
    
        for idx in selected:
            if 0 <= idx < len(self.model_rows):
                rec = self.model_rows[idx]
                self._selected_row_keys.add(self._row_key(rec))
    
    def _restore_grid_selection(self):
        """
        Восстанавливает выделение на текущем self.model_rows
        по ранее сохранённым ключам.
        """
        if not hasattr(self, "grid"):
            return
    
        indices: set[int] = set()
        alive_keys: set[str] = set()
    
        for idx, rec in enumerate(self.model_rows):
            key = self._row_key(rec)
            if key in self._selected_row_keys:
                indices.add(idx)
                alive_keys.add(key)
    
        # Оставляем только реально существующие выбранные строки
        # (если кого-то удалили из табеля — он уйдёт из selection)
        self._selected_row_keys &= {self._row_key(rec) for rec in self.model_rows_all}
    
        try:
            self.grid.set_selected_indices(indices)
        except Exception:
            pass
    
        self._update_selected_count()

    def _on_grid_selection_changed(self, selected_indices: set[int]):
        """
        Обновляет сохранённый набор выбранных сотрудников
        при обычных кликах пользователя по строкам грида.
        """
        visible_keys = {self._row_key(rec) for rec in self.model_rows}
    
        # Удаляем из сохранённого набора только ключи текущего видимого списка,
        # дальше добавим актуальные заново
        self._selected_row_keys -= visible_keys
    
        for idx in selected_indices:
            if 0 <= idx < len(self.model_rows):
                self._selected_row_keys.add(self._row_key(self.model_rows[idx]))
    
        self._update_selected_count()

    # --------------------------------------------------------
    # Справочники
    # --------------------------------------------------------

    def _load_spr_data_from_db(self):
        self.employees = load_employees_from_db()
        self.objects_full = load_objects_short_for_timesheet()

        self._fio_to_employees.clear()
        for emp in self.employees:
            fio = normalize_spaces(emp[0])
            self._fio_to_employees.setdefault(fio, []).append(emp)

        self.emp_names = sorted(
            {normalize_spaces(fio) for fio, _, _, _, _ in self.employees if normalize_spaces(fio)}
        )

        deps = sorted(
            {
                normalize_spaces(dep)
                for _, _, _, dep, _ in self.employees
                if normalize_spaces(dep)
            }
        )
        self.departments = ["Все"] + deps

        # ВАЖНО: Используем адрес "как есть" из базы объектов, только strip()
        self.address_options = sorted(
            {
                (addr.strip() if addr else "")
                for _, addr, _ in self.objects_full
                if addr and addr.strip()
            }
        )

    def _ensure_department_option(self, dep: str):
        dep = normalize_spaces(dep)
        if not dep:
            return
        values = list(self.cmb_department.cget("values") or self.departments or ["Все"])
        if dep not in values:
            values.append(dep)
            values = sorted(set(values), key=lambda x: (x != "Все", x))
            self.cmb_department.config(values=values)

    def _ensure_address_option(self, addr: str):
        addr = normalize_spaces(addr)
        if not addr:
            return
        if addr not in self.address_options:
            self.address_options.append(addr)
            self.address_options = sorted(set(self.address_options))
            self.cmb_address.set_completion_list(self.address_options)

    def _refresh_employee_selector_for_department(self, dep_sel: str):
        dep_sel = normalize_spaces(dep_sel)
        self._employee_display_to_data.clear()

        if dep_sel == "Все":
            allowed = list(self.employees)
        else:
            allowed = [emp for emp in self.employees if normalize_spaces(emp[3]) == dep_sel]

        for fio, tbn, pos, dep, work_schedule in allowed:
            display = self._resolve_employee_display(fio, tbn)
            self._employee_display_to_data[display] = (fio, tbn, pos, dep, work_schedule)

        self.allowed_fio_names = {normalize_spaces(fio) for fio, _, _, _, _ in allowed if normalize_spaces(fio)}

    # --------------------------------------------------------
    # UI
    # --------------------------------------------------------

    def _build_ui(self):
        self._build_ts_header()
        self._build_ts_top_form()
        self._build_ts_toolbar()
        self._build_ts_filter_bar()
        self._build_ts_grid()
        self._build_ts_bottom()

    def _ts_lbl(self, parent, text: str, row: int, col: int = 0, required: bool = False, **grid_kw):
        display = f"{text}{'  *' if required else ''}:"
        fg = TS_COLORS["warning"] if required else "#333"
        tk.Label(
            parent,
            text=display,
            font=("Segoe UI", 9),
            bg=TS_COLORS["panel"],
            fg=fg,
            anchor="e",
        ).grid(row=row, column=col, sticky="e", padx=(0, 6), pady=3, **grid_kw)

    def _build_ts_header(self):
        hdr = tk.Frame(self, bg=TS_COLORS["accent"], pady=4)
        hdr.pack(fill="x")

        title = "👁 Просмотр табеля" if self.read_only else "📋 Объектный табель"
        tk.Label(
            hdr,
            text=title,
            font=("Segoe UI", 12, "bold"),
            bg=TS_COLORS["accent"],
            fg="white",
            padx=12,
        ).pack(side="left")

        self.lbl_auto_save = tk.Label(
            hdr,
            text="Авто‑сохранение: нет",
            font=("Segoe UI", 8),
            bg=TS_COLORS["accent"],
            fg="#bbdefb",
            padx=10,
        )
        self.lbl_auto_save.pack(side="right")

    def _build_ts_top_form(self):
        outer = tk.Frame(self, bg=TS_COLORS["bg"])
        outer.pack(fill="x", padx=10, pady=(6, 2))
        outer.grid_columnconfigure(0, weight=1)
        outer.grid_columnconfigure(1, weight=2)

        self._build_ts_period_panel(outer)
        self._build_ts_object_panel(outer)

    def _build_ts_period_panel(self, parent):
        pnl = tk.LabelFrame(
            parent,
            text=" 📅 Период и подразделение ",
            font=("Segoe UI", 9, "bold"),
            bg=TS_COLORS["panel"],
            fg=TS_COLORS["accent"],
            relief="groove",
            bd=1,
            padx=10,
            pady=8,
        )
        pnl.grid(row=0, column=0, sticky="nsew", padx=(0, 4), pady=2)
        pnl.grid_columnconfigure(1, weight=1)

        row = 0
        self._ts_lbl(pnl, "Подразделение", row, required=True)
        self.cmb_department = ttk.Combobox(pnl, state="readonly", values=self.departments, width=36)
        self.cmb_department.grid(row=row, column=1, columnspan=3, sticky="ew", pady=3)
        self.cmb_department.bind("<<ComboboxSelected>>", lambda _e: self._on_department_select())
        row += 1

        self._ts_lbl(pnl, "Месяц", row, required=True)
        self.cmb_month = ttk.Combobox(
            pnl,
            state="readonly",
            width=13,
            values=[month_name_ru(i) for i in range(1, 13)],
        )
        self.cmb_month.grid(row=row, column=1, sticky="w", pady=3)
        self.cmb_month.current(datetime.now().month - 1)
        self.cmb_month.bind("<<ComboboxSelected>>", lambda _e: self._on_period_change())

        tk.Label(
            pnl,
            text="Год  *:",
            font=("Segoe UI", 9),
            bg=TS_COLORS["panel"],
            fg=TS_COLORS["warning"],
            anchor="e",
        ).grid(row=row, column=2, sticky="e", padx=(12, 6), pady=3)

        self.spn_year = tk.Spinbox(pnl, from_=2000, to=2100, width=6, command=self._on_period_change)
        self.spn_year.grid(row=row, column=3, sticky="w", pady=3)
        self.spn_year.bind("<FocusOut>", lambda _e: self._on_period_change())

    def _build_ts_object_panel(self, parent):
        pnl = tk.LabelFrame(
            parent,
            text=" 📍 Объект ",
            font=("Segoe UI", 9, "bold"),
            bg=TS_COLORS["panel"],
            fg=TS_COLORS["accent"],
            relief="groove",
            bd=1,
            padx=10,
            pady=8,
        )
        pnl.grid(row=0, column=1, sticky="nsew", padx=(4, 0), pady=2)
        pnl.grid_columnconfigure(1, weight=1)

        row = 0
        self._ts_lbl(pnl, "Адрес объекта", row, required=True)
        self.cmb_address = AutoCompleteCombobox(pnl, width=42, font=("Segoe UI", 9))
        self.cmb_address.set_completion_list(self.address_options)
        self.cmb_address.grid(row=row, column=1, columnspan=3, sticky="ew", pady=3)
        self.cmb_address.bind("<<ComboboxSelected>>", lambda _e: self._on_address_select())
        self.cmb_address.bind("<Return>", lambda _e: self._on_address_select())
        row += 1

        self._ts_lbl(pnl, "ID объекта", row)
        id_frame = tk.Frame(pnl, bg=TS_COLORS["panel"])
        id_frame.grid(row=row, column=1, columnspan=3, sticky="ew", pady=3)

        self.cmb_object_id = ttk.Combobox(id_frame, state="readonly", values=[], width=22)
        self.cmb_object_id.pack(side="left")
        self.cmb_object_id.bind("<<ComboboxSelected>>", lambda _e: self._on_object_id_select())

        tk.Label(
            id_frame,
            text="← подставляется автоматически по адресу",
            font=("Segoe UI", 7),
            fg="#888",
            bg=TS_COLORS["panel"],
        ).pack(side="left", padx=8)

    def _ts_btn(
        self,
        parent,
        text: str,
        cmd,
        side="left",
        padx=3,
        pady=0,
        width=None,
        edit_action: bool = True,
    ):
        button = ttk.Button(
            parent,
            text=text,
            command=cmd,
            width=width,
        )
        button.pack(
            side=side,
            padx=padx,
            pady=pady,
        )
    
        if edit_action:
            if not hasattr(self, "_edit_widgets"):
                self._edit_widgets = []
    
            self._edit_widgets.append(button)
    
        return button

    def _build_ts_toolbar(self):
        border_color = TS_COLORS.get("border", "#c9d3df")
    
        bar = tk.Frame(self, bg=TS_COLORS["accent_light"], relief="flat")
        bar.pack(fill="x", padx=10, pady=(4, 0))
    
        left = tk.Frame(bar, bg=TS_COLORS["accent_light"])
        left.pack(side="left", fill="x", expand=True)
    
        actions = tk.Frame(bar, bg=TS_COLORS["accent_light"])
        actions.pack(side="right", anchor="n", padx=(10, 4), pady=4)
    
        # --- Верхний ряд ---
        row1 = tk.Frame(left, bg=TS_COLORS["accent_light"])
        row1.pack(fill="x", pady=(4, 2))
    
        self._ts_btn(row1, "Добавить подразделение", self.add_department_all, side="left", padx=(4, 3))
        self._ts_btn(row1, "Выбрать сотрудников", self.add_department_partial, side="left", padx=3)
    
        tk.Frame(row1, bg=border_color, width=1, height=24).pack(side="left", padx=8, fill="y")
    
        self._ts_btn(row1, "Заполнить табель", self.fill_timesheet_by_schedules, side="left", padx=3)
        self._ts_btn(row1, "Время выбранным", self.fill_time_selected, side="left", padx=3)
        self._ts_btn(row1, "Часы всем", self.fill_hours_all, side="left", padx=3)
        self._ts_btn(row1, "Очистить часы", self.clear_all_rows, side="left", padx=3)
        self._ts_btn(
            row1,
            "Снять выделение",
            self.clear_selection,
            side="left",
            padx=3,
            edit_action=False,
        )
    
        # --- Нижний ряд ---
        row2 = tk.Frame(left, bg=TS_COLORS["accent_light"])
        row2.pack(fill="x", pady=(0, 4))
    
        self._ts_btn(row2, "Импорт Excel", self.import_from_excel, side="left", padx=(4, 3))
        self._ts_btn(row2, "Копировать из месяца", self.copy_from_month, side="left", padx=3)
        self._ts_btn(row2, "Загрузить СКУД", self.import_from_skud, side="left", padx=3)
    
        # --- Правый блок действий ---
        btn_save = tk.Button(
            actions,
            text="Сохранить",
            font=("Segoe UI", 9, "bold"),
            bg=TS_COLORS["btn_save_bg"],
            fg=TS_COLORS["btn_save_fg"],
            activebackground="#0d47a1",
            activeforeground="white",
            relief="flat",
            cursor="hand2",
            padx=14,
            pady=4,
            command=self.save_all,
            width=14,
        )
        btn_save.pack(fill="x", pady=(0, 4))
        btn_save.bind("<Enter>", lambda _e: btn_save.config(bg="#0d47a1"))
        btn_save.bind("<Leave>", lambda _e: btn_save.config(bg=TS_COLORS["btn_save_bg"]))

        self._btn_lock_ref = tk.Button(
            actions,
            text="Закрыть табель",
            font=("Segoe UI", 9, "bold"),
            bg="#c97a20",
            fg="white",
            activebackground="#a85f12",
            activeforeground="white",
            relief="flat",
            cursor="hand2",
            padx=14,
            pady=4,
            command=self.close_timesheet,
            width=14,
        )
        self._btn_lock_ref.pack(fill="x", pady=(0, 4))

        if self._is_admin():
            self._btn_unlock_ref = ttk.Button(
                actions,
                text="Разблокировать",
                command=self.unlock_timesheet,
                width=16,
            )
            self._btn_unlock_ref.pack(fill="x", pady=(0, 4))
    
        self._btn_export_ref = ttk.Button(
            actions,
            text="Выгрузить Excel",
            command=self.export_current_timesheet_to_excel,
            width=16,
        )
        self._btn_export_ref.pack(fill="x")
    
        self._toolbar_frame = bar
        self._btn_save_ref = btn_save
    
        if self.read_only:
            for container in (row1, row2):
                for child in container.winfo_children():
                    try:
                        child.configure(state="disabled")
                    except Exception:
                        pass
    
            try:
                btn_save.configure(state="disabled")
            except Exception:
                pass

    def _build_ts_filter_bar(self):
        border_color = TS_COLORS.get("border", "#c9d3df")
    
        bar = tk.Frame(self, bg=TS_COLORS["bg"], pady=2)
        bar.pack(fill="x", padx=10, pady=(4, 0))
    
        tk.Label(
            bar,
            text="🔍 Поиск (ФИО / таб. №):",
            font=("Segoe UI", 9),
            bg=TS_COLORS["bg"],
        ).pack(side="left")
    
        ent_filter = ttk.Entry(bar, textvariable=self.var_filter, width=36)
        ent_filter.pack(side="left", padx=(4, 8))
    
        def on_filter_click(_event):
            if hasattr(self, "grid") and self.grid is not None:
                try:
                    self.grid.close_editor(commit=True)
                except Exception:
                    pass
            self.after_idle(lambda: ent_filter.focus_set())
    
        ent_filter.bind("<Button-1>", on_filter_click)
    
        ttk.Button(bar, text="Очистить", command=self._clear_filter).pack(side="left")
    
        tk.Frame(bar, bg=border_color, width=1).pack(side="left", fill="y", padx=12)
    
        tk.Label(
            bar,
            text="Бригадир:",
            font=("Segoe UI", 9),
            bg=TS_COLORS["bg"],
        ).pack(side="left")
    
        self.cmb_brigadier = ttk.Combobox(
            bar,
            state="readonly",
            width=30,
            values=["Все"],
            textvariable=self.var_brigadier,
        )
        self.cmb_brigadier.pack(side="left", padx=(4, 0))
        self.cmb_brigadier.bind("<<ComboboxSelected>>", lambda _e: self._apply_filter())
        
        tk.Frame(bar, bg=border_color, width=1).pack(side="left", fill="y", padx=12)

        ttk.Checkbutton(
            bar,
            text="Подсвечивать графики",
            variable=self.var_show_schedule,
            command=self._on_toggle_schedule_highlight,
        ).pack(side="left", padx=(0, 4))
    
        def _on_filter_key(_e=None):
            try:
                if self._filter_job is not None:
                    self.after_cancel(self._filter_job)
            except Exception:
                pass
            self._filter_job = self.after(120, self._apply_filter)
    
        ent_filter.bind("<KeyRelease>", _on_filter_key)

    def _build_ts_grid(self):
        main_frame = tk.Frame(
            self,
            bg=TS_COLORS["panel"],
            highlightbackground=TS_COLORS.get("border", "#c9d3df"),
            highlightthickness=1,
            bd=0,
        )
        main_frame.pack(
            fill="both",
            expand=True,
            padx=10,
            pady=(4, 4),
        )
        main_frame.grid_rowconfigure(0, weight=1)
        main_frame.grid_columnconfigure(0, weight=1)
    
        self.grid = VirtualTimesheetGrid(
            main_frame,
            get_year_month=self.get_year_month,
            on_change=self._on_cell_changed,
            on_delete_row=self._grid_delete_row,
            on_selection_change=self._on_grid_selection_changed,
            is_cell_editable=self._is_cell_editable,
            row_height=22,
            colpx=self.COLPX,
            read_only=self.read_only,
        )
    
        self.grid.grid(row=0, column=0, sticky="nsew")
    
        try:
            self.grid.set_schedule_highlight_enabled(
                bool(self.var_show_schedule.get())
            )
        except Exception:
            pass
    
        self.after(60, self.grid.refresh)
        self.after(180, self.grid.refresh)

    def _build_ts_bottom(self):
        bottom = tk.Frame(self, bg=TS_COLORS["accent_light"], pady=5)
        bottom.pack(fill="x", padx=10, pady=(0, 8))

        self.lbl_object_total = tk.Label(
            bottom,
            text="Сотрудников: 0 | Дней: 0 | Часов: 0",
            font=("Segoe UI", 9, "bold"),
            fg=TS_COLORS["accent"],
            bg=TS_COLORS["accent_light"],
        )
        self.lbl_object_total.pack(side="left", padx=10)

        self.lbl_selected_count = tk.Label(
            bottom,
            text="Выбрано строк: 0",
            font=("Segoe UI", 9, "bold"),
            fg=TS_COLORS["warning"],
            bg=TS_COLORS["accent_light"],
        )
        self.lbl_selected_count.pack(side="left", padx=(20, 10))

        if self.read_only:
            tk.Label(
                bottom,
                text="👁 Режим просмотра — изменения недоступны",
                font=("Segoe UI", 9, "italic"),
                fg=TS_COLORS["warning"],
                bg=TS_COLORS["accent_light"],
            ).pack(side="right", padx=10)

    # --------------------------------------------------------
    # Инициализация
    # --------------------------------------------------------

    def _init_ts_values(self):
        self._suppress_events = True
        try:
            deps = self.departments or ["Все"]

            saved_dep = None
            try:
                if get_selected_department_from_config:
                    saved_dep = get_selected_department_from_config()
            except Exception:
                logger.exception("Ошибка чтения подразделения из конфигурации")

            init_dep = self._init_department or saved_dep or (deps[0] if deps else "Все")
            self._ensure_department_option(init_dep)
            self.cmb_department.set(init_dep if init_dep in (self.cmb_department.cget("values") or deps) else deps[0])

            self.spn_year.delete(0, "end")
            self.spn_year.insert(0, str(self._init_year or datetime.now().year))

            if self._init_month and 1 <= self._init_month <= 12:
                self.cmb_month.current(self._init_month - 1)
            else:
                self.cmb_month.current(datetime.now().month - 1)

            if self._active_header_id:
                header = load_timesheet_full_by_header_id(self._active_header_id)
                if header:
                    if self.owner_user_id is None and header.get("user_id"):
                        self.owner_user_id = int(header["user_id"])

                    hist_dep = normalize_spaces(header.get("department") or "")
                    
                    hist_oid = str(header.get("object_id") or "").strip()
                    hist_addr = str(header.get("object_addr") or "").strip()
                    
                    # ПРИОРИТЕТ: берем точный адрес из базы objects по ID объекта!
                    # Это исцеляет любые рассинхроны при открытии табеля
                    if hist_oid:
                        for code, a, _ in self.objects_full:
                            if code and code.strip() == hist_oid:
                                hist_addr = a.strip()
                                break

                    hist_year = int(header.get("year") or self._safe_get_year())
                    hist_month = int(header.get("month") or (self.cmb_month.current() + 1))

                    self._ensure_department_option(hist_dep)
                    self.cmb_department.set(hist_dep or "Все")

                    self.spn_year.delete(0, "end")
                    self.spn_year.insert(0, str(hist_year))

                    if 1 <= hist_month <= 12:
                        self.cmb_month.current(hist_month - 1)

                    self._ensure_address_option(hist_addr)
                    self.cmb_address.set(hist_addr)

                    self._sync_object_id_values_silent()
                    if hist_oid:
                        values = list(self.cmb_object_id.cget("values") or [])
                        if hist_oid not in values:
                            values.append(hist_oid)
                            self.cmb_object_id.config(values=values)
                        self.cmb_object_id.set(hist_oid)

            else:
                # Открывается новый табель по переданным параметрам
                init_oid = str(self._init_object_id or "").strip()
                init_addr = str(self._init_object_addr or "").strip()
                
                # Подтягиваем актуальный адрес по ID
                if init_oid:
                    for code, a, _ in self.objects_full:
                        if code and code.strip() == init_oid:
                            init_addr = a.strip()
                            break

                if init_addr:
                    self._ensure_address_option(init_addr)
                    self.cmb_address.set(init_addr)

                if init_oid:
                    self._sync_object_id_values_silent()
                    values = list(self.cmb_object_id.cget("values") or [])
                    if init_oid not in values:
                        values.append(init_oid)
                        self.cmb_object_id.config(values=values)
                    self.cmb_object_id.set(init_oid)

            self._refresh_employee_selector_for_department(normalize_spaces(self.cmb_department.get() or "Все"))
        finally:
            self._suppress_events = False
            self._initializing = False

        self._load_existing_rows()

    # --------------------------------------------------------
    # Контекст / переключение
    # --------------------------------------------------------

    def _sync_object_id_values_silent(self):
        # Берем чистый текст из комбобокса, не меняя внутренние пробелы
        addr = self.cmb_address.get().strip()
        
        objects_for_addr = [
            (code.strip(), a.strip(), short_name)
            for (code, a, short_name) in self.objects_full
            if a and a.strip() == addr
        ]
        
        if not objects_for_addr:
            loaded_addr = self._loaded_context.get("object_addr") if hasattr(self, "_loaded_context") else None
            if loaded_addr and addr == loaded_addr:
                return

            self.cmb_object_id.config(state="normal", values=[])
            self.cmb_object_id.set("")
            return

        ids = sorted({code for code, _, _ in objects_for_addr if code})
        cur = self.cmb_object_id.get().strip()

        self.cmb_object_id.config(state="readonly", values=ids)
        if cur and cur in ids:
            return
        if len(ids) == 1:
            self.cmb_object_id.set(ids[0])
        else:
            if cur not in ids:
                self.cmb_object_id.set("")

    def _on_period_change(self):
        if self._initializing or self._suppress_events:
            return

        try:
            self.grid.close_editor(commit=True)
        except Exception:
            pass

        if not self._confirm_leave_with_unsaved():
            self._restore_controls_to_loaded_context()
            return
            
        self._active_header_id = None
        self._clear_schedule_cache()
        self._load_existing_rows()

    def _on_department_select(self):
        if self._initializing or self._suppress_events:
            return

        if not self._confirm_leave_with_unsaved():
            self._restore_controls_to_loaded_context()
            return

        dep_sel = normalize_spaces(self.cmb_department.get() or "Все")
        try:
            if set_selected_department_in_config:
                set_selected_department_in_config(dep_sel)
        except Exception:
            logger.exception("Не удалось сохранить выбранное подразделение в конфигурацию")

        self._refresh_employee_selector_for_department(dep_sel)
        self._active_header_id = None
        self._clear_schedule_cache()
        self._load_existing_rows()

    def _on_address_change(self, ask_user: bool = True):
        addr = self.cmb_address.get().strip()
        objects_for_addr = [
            (code.strip(), a.strip(), short_name)
            for (code, a, short_name) in self.objects_full
            if a and a.strip() == addr
        ]

        if not objects_for_addr:
            self.cmb_object_id.config(state="normal", values=[])
            self.cmb_object_id.set("")
            return

        ids = sorted({code for code, _, _ in objects_for_addr if code})
        current_oid = self.cmb_object_id.get().strip()
        self.cmb_object_id.config(state="readonly", values=ids)

        if current_oid and current_oid in ids:
            return

        if len(ids) == 1:
            self.cmb_object_id.set(ids[0])
            return

        if not ask_user or getattr(self, "_suppress_object_id_dialog", False):
            self.cmb_object_id.set("")
            return

        dlg = SelectObjectIdDialog(self, objects_for_addr, addr)
        self.wait_window(dlg)

        selected_id = (dlg.result or "").strip()
        if selected_id and selected_id in ids:
            self.cmb_object_id.set(selected_id)
        else:
            self.cmb_object_id.set("")

    def _on_address_select(self):
        if self._initializing or self._suppress_events:
            return

        if not self._confirm_leave_with_unsaved():
            self._restore_controls_to_loaded_context()
            return

        self._active_header_id = None
        self._clear_schedule_cache()
        self._on_address_change(ask_user=True)
        self._load_existing_rows()

    def _on_object_id_select(self):
        if self._initializing or self._suppress_events:
            return

        if not self._confirm_leave_with_unsaved():
            self._restore_controls_to_loaded_context()
            return

        self._active_header_id = None
        self._clear_schedule_cache()
        self._load_existing_rows()

    def _clear_filter(self):
        try:
            self.var_filter.set("")
            self.var_brigadier.set("Все")
        except Exception:
            pass
        self._apply_filter()

    def _parse_selected_brigadier_tbn(self) -> str | None:
        s = normalize_spaces(self.var_brigadier.get() or "Все")
        if s == "Все":
            return None
        if s == "Без бригадира":
            return ""
        if s.endswith(")") and "(" in s:
            tbn = s[s.rfind("(") + 1 : -1].strip()
            return normalize_tbn(tbn) or None
        return None

    # --------------------------------------------------------
    # Загрузка табеля
    # --------------------------------------------------------

    def _reload_brigadier_filter_data(self):
        dep = normalize_spaces(self.cmb_department.get() or "")
        if not dep or dep == "Все":
            self._brig_assign = {}
            self._brig_names = {}
            try:
                self.cmb_brigadier.configure(values=["Все"])
                self.var_brigadier.set("Все")
            except Exception:
                pass
            return

        try:
            self._brig_assign = load_brigadier_assignments_for_department(dep)
            self._brig_names = load_brigadier_names_for_department(dep)
        except Exception:
            logger.exception("Ошибка загрузки фильтра бригадиров")
            self._brig_assign = {}
            self._brig_names = {}
            try:
                self.cmb_brigadier.configure(values=["Все"])
                self.var_brigadier.set("Все")
            except Exception:
                pass
            return

        options = ["Все", "Без бригадира"]
        pairs = []
        for tbn, fio in self._brig_names.items():
            fio = normalize_spaces(fio)
            if fio:
                pairs.append((fio.lower(), f"{fio} ({tbn})"))

        for _k, label in sorted(pairs):
            options.append(label)

        cur = normalize_spaces(self.var_brigadier.get() or "Все")
        self.cmb_brigadier.configure(values=options)
        if cur not in options:
            self.var_brigadier.set("Все")

    def _show_fired_employees_warning_on_load(self, fired_rows: List[Dict[str, Any]], year: int, month: int):
        if not fired_rows:
            return
    
        month_ru = month_name_ru(month) if 1 <= month <= 12 else str(month)
    
        before_period = []
        in_period = []
        other = []
    
        for item in fired_rows:
            fio = normalize_spaces(item.get("fio") or "")
            tbn = normalize_tbn(item.get("tbn"))
            dismissal_date = item.get("dismissal_date")
    
            line = f"• {fio}"
            if tbn:
                line += f" (таб. № {tbn})"
            if dismissal_date:
                line += f" — дата увольнения: {dismissal_date.strftime('%d.%m.%Y')}"
    
            if dismissal_date:
                if dismissal_date.year < year or (dismissal_date.year == year and dismissal_date.month < month):
                    before_period.append(line)
                elif dismissal_date.year == year and dismissal_date.month == month:
                    in_period.append(line)
                else:
                    other.append(line)
            else:
                other.append(line)
    
        parts = [
            "⚠️ В табеле обнаружены уволенные сотрудники.\n",
            f"Период табеля: {month_ru} {year} г.\n",
        ]
    
        if before_period:
            parts.append("Уволены до начала периода:\n" + "\n".join(before_period[:15]))
            if len(before_period) > 15:
                parts.append(f"... и ещё {len(before_period) - 15}")
    
        if in_period:
            parts.append("\nУволены в течение периода:\n" + "\n".join(in_period[:15]))
            if len(in_period) > 15:
                parts.append(f"... и ещё {len(in_period) - 15}")
    
        if other:
            parts.append("\nПомечены как уволенные:\n" + "\n".join(other[:15]))
            if len(other) > 15:
                parts.append(f"... и ещё {len(other) - 15}")
    
        parts.append("\nПроверьте корректность строк табеля.")
    
        messagebox.showwarning(
            "Уволенные сотрудники",
            "\n".join(parts),
            parent=self,
        )    
        
    def _show_suspicious_warning_on_load(self, suspicious: List[Dict[str, Any]]):
        lines = []
        for item in suspicious[:10]:
            fio = item.get("fio", "")
            day = item.get("day", "?")
            raw = item.get("raw", "")
            parsed = item.get("parsed")
            parsed_str = f"{parsed:.2f}" if isinstance(parsed, (int, float)) else "?"
            lines.append(f"  • {fio}, день {day}: '{raw}' → {parsed_str} ч.")

        msg = (
            f"⚠️ Обнаружено {len(suspicious)} подозрительных значений\n"
            f"(более {MAX_HOURS_PER_DAY} часов в сутки).\n\n"
            f"Возможно, пропущена точка/запятая (825 → 8.25).\n\n"
        )
        if lines:
            msg += "Примеры:\n" + "\n".join(lines)
            if len(suspicious) > 10:
                msg += f"\n  ... и ещё {len(suspicious) - 10}"

        messagebox.showwarning("⚠️ Подозрительные значения", msg, parent=self)

    def _reset_lock_state(self):
        self.lock_level = 0
        self.locked_at = None
        self.locked_by = None
        self._locked_hours_snapshot.clear()
    
    
    def _load_lock_state(self):
        """
        Загружает статус блокировки текущего заголовка.
        """
    
        self.lock_level = 0
        self.locked_at = None
        self.locked_by = None
    
        if not self._active_header_id:
            return
    
        try:
            full = load_timesheet_full_by_header_id(
                int(self._active_header_id)
            )
        except Exception:
            logger.exception(
                "Не удалось загрузить состояние блокировки header_id=%s",
                self._active_header_id,
            )
            return
    
        if not full:
            return
    
        self.lock_level = int(full.get("lock_level") or 0)
        self.locked_at = full.get("locked_at")
        self.locked_by = full.get("locked_by")
    
    
    def _capture_locked_hours_snapshot(self):
        """
        Сохраняет строки и дни 1–15 в том виде, в котором они были загружены.
    
        При закрытой первой половине нельзя:
        - менять дни 1–15;
        - удалять сотрудников;
        - добавлять сотрудников с заполненными закрытыми днями.
        """
    
        self._locked_hours_snapshot.clear()
    
        if self.lock_level != 1:
            return
    
        year, month = self.get_year_month()
    
        for rec in self.model_rows_all:
            row_key = self._row_key(rec)
            hours = normalize_hours_list(
                rec.get("hours"),
                year,
                month,
            )
    
            self._locked_hours_snapshot[row_key] = tuple(hours[:15])
    
    
    def _validate_locked_hours_before_save(self) -> Optional[str]:
        if self._can_edit_locked_timesheet():
            return None
    
        if self._forced_read_only:
            return "Табель открыт только для просмотра."
    
        if self.lock_level == 2:
            return "Табель полностью закрыт для редактирования."
    
        if self.lock_level != 1:
            return None
    
        year, month = self.get_year_month()
    
        current_snapshot: dict[str, tuple[Any, ...]] = {}
    
        for rec in self.model_rows_all:
            row_key = self._row_key(rec)
            hours = normalize_hours_list(
                rec.get("hours"),
                year,
                month,
            )
            current_snapshot[row_key] = tuple(hours[:15])
    
        old_keys = set(self._locked_hours_snapshot)
        current_keys = set(current_snapshot)
    
        deleted_keys = old_keys - current_keys
        if deleted_keys:
            return (
                "Нельзя удалять сотрудников после закрытия "
                "первой половины месяца."
            )
    
        for row_key, old_hours in self._locked_hours_snapshot.items():
            new_hours = current_snapshot.get(row_key)
    
            if new_hours != old_hours:
                return (
                    "Обнаружено изменение закрытых дней 1–15. "
                    "Сохранение отменено."
                )
    
        return None
    
    
    def _refresh_lock_level_before_save(self) -> Optional[str]:
        """
        Повторно проверяет блокировку в БД перед сохранением.
    
        Это защищает от ситуации, когда табель закрыли в другом окне.
        """
    
        if self._can_edit_locked_timesheet():
            return None
    
        if not self._active_header_id:
            return None
    
        try:
            db_lock_level = int(
                get_timesheet_lock_level(
                    int(self._active_header_id)
                )
                or 0
            )
        except Exception as exc:
            logger.exception("Не удалось проверить блокировку перед сохранением")
            return f"Не удалось проверить состояние блокировки:\n{exc}"
    
        if db_lock_level > self.lock_level:
            self.lock_level = db_lock_level
            self._apply_lock_state()
    
            return (
                "Табель был закрыт в другом окне. "
                "Откройте табель заново."
            )
    
        self.lock_level = db_lock_level
        return None

    def _load_existing_rows(
        self,
        object_id=None,
        object_addr=None,
        department=None,
        year=None,
        month=None,
        header_id=None,
    ):

        self._stop_load_stream()
        self._loading = True
    
        # --- 1. Разрешаем контекст -------------------------------------------

        # Приоритет: явные аргументы -> живые контролы окна -> сохранённый контекст.
        live = self._capture_current_context()
    
        hdr_id = header_id or self._active_header_id
    
        object_id = object_id if object_id is not None else (live.get("object_id") or "")
        object_addr = object_addr if object_addr is not None else (live.get("object_addr") or "")
        department = department if department is not None else (live.get("department") or "")
        year = year if year is not None else live.get("year")
        month = month if month is not None else live.get("month")
    
        # --- 2. Мета табеля ---------------------------------------------------
        meta = None
        try:
            if hdr_id:
                meta = load_timesheet_header_meta_by_id(int(hdr_id))
    
            if meta is None and object_addr and year and month:
                meta = load_timesheet_header_meta(
                    object_id or "",
                    object_addr,
                    department or "",
                    int(year),
                    int(month),
                    self.owner_user_id,
                )
        except Exception:
            logger.exception(
                "Не удалось загрузить заголовок табеля (header_id=%r, object_addr=%r)",
                hdr_id, object_addr,
            )
            self._load_failed("Не удалось получить заголовок табеля. Откройте его заново.")
            return
    
        if not meta:
            # Табеля ещё нет — штатная ситуация для нового месяца.
            self._load_header_id = None
            self._load_total = 0
            self._load_done = 0
            self._load_version = None
            self._load_iter = None
            self._load_key = None
            self._load_buffer = []
            self._loading = False
    
            self.model_rows_all = []
            self.model_rows = []
            self._selected_row_keys.clear()
            self._dirty = False
    
            self.grid.set_rows([])
            self._set_load_progress(0, 0)
    
            self.lock_level = 0
            self.locked_at = None
            self.locked_by = None
            self._locked_hours_snapshot.clear()
            self._apply_lock_state()
    
            self._loaded_context = {
                "department": normalize_spaces(department or ""),
                "year": int(year or self._safe_get_year()),
                "month": int(month or (self.cmb_month.current() + 1)),
                "object_addr": str(object_addr or "").strip(),
                "object_id": str(object_id or "").strip(),
                "header_id": None,
            }
    
            self._reload_brigadier_filter_data()
            self._recalc_object_total()
            self._update_selected_count()
            return
    
        # --- 3. Состояние загрузки -------------------------------------------
        self._load_header_id = int(meta["id"])
        self._active_header_id = int(meta["id"])
        self._load_total = int(meta["row_count"])
        self._load_done = 0
        self._load_version = meta["updated_at"]
        self._load_key = (
            meta["object_id"],
            meta["object_addr"],
            meta["department"],
            int(meta["year"]),
            int(meta["month"]),
        )
    
        self.grid.set_rows([])
        self._set_load_progress(0, self._load_total)
        self._load_buffer = []
    
        # --- 4. Поток ---------------------------------------------------------
        try:
            self._load_iter = iter_timesheet_rows_paged(
                self._load_header_id,
                year=int(meta["year"]),
                month=int(meta["month"]),
                with_schedule=True,
            )
        except Exception:
            logger.exception("Не удалось открыть поток загрузки строк табеля")
            self._load_failed("Не удалось открыть табель. Попробуйте ещё раз.")
            return
    
        self._load_token += 1
        token = self._load_token
        self._version_checked_at = 0.0
        self.after(1, lambda: self._stream_next_chunk(token))

    def _stream_next_chunk(self, token=None):
        # Тик от предыдущего табеля: молча выходим, новый генератор не трогаем.
        if token != self._load_token:
            return
    
        it = self._load_iter
        if it is None:
            return
    
        # Версию проверяем не чаще раза в _STREAM_VERSION_CHECK_S:
        # иначе на каждые 20 строк уходит лишний round-trip к БД.
        now = time.monotonic()
        if now - self._version_checked_at >= _STREAM_VERSION_CHECK_S:
            self._version_checked_at = now
    
            try:
                version = get_timesheet_header_version(self._load_header_id)
            except Exception:
                logger.exception(
                    "Не удалось проверить версию табеля header_id=%s",
                    self._load_header_id,
                )
                self._stop_load_stream()
                self._load_failed(
                    "Не удалось проверить состояние табеля. Откройте его заново."
                )
                return
    
            if (
                version is not None
                and self._load_version is not None
                and version != self._load_version
            ):
                logger.info(
                    "Табель header_id=%s изменён во время загрузки",
                    self._load_header_id,
                )
                self._stop_load_stream()
                self.after(1, self._reload_after_external_save)
                return
    
        finished = False
        failed = False
    
        for _ in range(_STREAM_ROWS_PER_TICK):
            try:
                row = next(it)
            except StopIteration:
                finished = True
                break
            except Exception:
                logger.exception(
                    "Ошибка чтения страницы табеля header_id=%s",
                    self._load_header_id,
                )
                failed = True
                break
    
            self._stream_collect_row(row)
            self._load_done += 1
    
        if failed:
            self._load_iter = None
            self._load_failed("Ошибка загрузки табеля. Откройте его заново.")
            return
    
        self._set_load_progress(self._load_done, self._load_total)
    
        if finished:
            self._load_iter = None
            self._stream_finish()
            return
    
        # after(1), а не after(0): нулевая цепочка таймеров в Tk выполняется
        # раньше обработки событий сокета и душит сама себя.
        self.after(1, lambda: self._stream_next_chunk(token))

    def _stream_collect_row(self, row):
    
        self._load_buffer.append(row)

    @staticmethod
    def _format_number(value):

        """4.0 -> '4', 7.5 -> '7.5', None -> ''."""
        if value is None:
            return ""
        if isinstance(value, float):
            if value.is_integer():
                return str(int(value))
            return f"{value:g}"
        return str(value)

    def _stream_finish(self):
        rows = self._load_buffer
        self._load_buffer = []
    
        self._set_load_progress(len(rows), max(self._load_total, len(rows)))
        try:
            self._apply_loaded_rows(rows)
        except Exception:
            logger.exception("Не удалось отобразить загруженный табель")
            self._loading = False
            self._grid_refresh(rows_changed=False)
            self._load_failed(
                "Табель загружен, но не удалось отобразить строки.\n"
                "Подробности — в логе приложения."
            )
    
    def _apply_loaded_rows(self, rows):
        model = [to_grid_row(r) for r in rows]
    
        self.model_rows_all = list(model)
        self.model_rows = list(model)
        self._selected_row_keys.clear()
        self._dirty = False
        self._loading = False
        self._reload_attempts = 0
    
        grid = self.grid
        grid.set_rows(self.model_rows)
        grid.set_schedule_highlight_enabled(bool(self.var_show_schedule.get()))
    
        # Контекст открытого табеля — нужен для откатов контролов
        # и для последующих перезагрузок без потери адреса/подразделения.
        oid, addr, dep, yr, mo = (self._load_key or (None, None, None, 0, 0))
        self._loaded_context = {
            "department": normalize_spaces(dep or ""),
            "year": int(yr or self._safe_get_year()),
            "month": int(mo or (self.cmb_month.current() + 1)),
            "object_addr": str(addr or "").strip(),
            "object_id": str(oid or "").strip(),
            "header_id": self._active_header_id,
        }
    
        self._reload_brigadier_filter_data()
        self._recalc_object_total()
        self._update_selected_count()
    
        # Блокировка и снимок дней 1–15 — иначе первое сохранение
        # упадёт с «табель закрыт в другом окне».
        self._load_lock_state()
        self._capture_locked_hours_snapshot()
        self._apply_lock_state()
    
        self._set_status_text(
            f"Загружено: {datetime.now().strftime('%d.%m.%Y %H:%M:%S')}",
            fg="#bbdefb",
        )
    
        self.after(200, self._post_load_checks)
    
    def _post_load_checks(self):
        """
        Предупреждения, которые показывал старый монолитный загрузчик:
        подозрительные часы и уволенные сотрудники в табеле.
        """
        if not self.model_rows_all:
            return
    
        year, month = self.get_year_month()
    
        try:
            suspicious = find_suspicious_cells(self.model_rows_all, year, month)
        except Exception:
            logger.exception("Не удалось проверить подозрительные значения после загрузки")
            suspicious = []
    
        if suspicious:
            self._show_suspicious_warning_on_load(suspicious)
    
        try:
            fired = find_fired_employees_in_timesheet(self.model_rows_all, year, month)
        except TypeError:
            logger.warning(
                "find_fired_employees_in_timesheet: неожиданная сигнатура, "
                "проверка уволенных пропущена"
            )
            fired = []
        except Exception:
            logger.exception("Не удалось проверить уволенных после загрузки")
            fired = []
    
        if fired:
            self._show_fired_employees_warning_on_load(fired, year, month)
    
    def _stop_load_stream(self):
        """
        Обязательно вызывать при переключении табеля и в destroy().
        Закрывает генератор, а его блок finally вернёт соединение в пул.
        """

        self._load_token += 1
        self._load_header_id = None
   
        it = getattr(self, "_load_iter", None)
        self._load_iter = None
    
        if it is None:
            return
    
        try:
            it.close()
        except Exception:
            logger.exception("Не удалось корректно закрыть поток загрузки табеля")
    
    def _reload_after_external_save(self):
        key = getattr(self, "_load_key", None)
        if not key:
            return

        self._reload_attempts += 1
        if self._reload_attempts > 3:
            self._reload_attempts = 0
            self._loading = False
            self._load_failed(
                "Табель меняется слишком часто. "
                "Закройте и откройте его заново."
            )
            return
    
    
        object_id, object_addr, department, year, month = key
        self._load_existing_rows(object_id, object_addr, department, year, month)
    

    def _load_failed(self, message):
        logger.error("Загрузка табеля прервана: %s", message)
        self._load_iter = None
        self._loading = False
        self._load_buffer = []
        self._set_load_progress(self._load_done, self._load_total)
        messagebox.showwarning("Табель", message)
    
    def _set_load_progress(self, done, total):
        self._load_progress_text = (
            f"Загрузка табеля: {done} из {total} строк"
            if total
            else f"Загрузка табеля: {done} строк"
        )
        set_status = getattr(self.app_ref, "set_status", None)
        if callable(set_status):
            try:
                set_status(self._load_progress_text)
            except Exception:
                pass
    
    # --------------------------------------------------------
    # Фильтр / итоги
    # --------------------------------------------------------

    def _apply_filter(self):
        self._filter_job = None
    
        # Сначала запоминаем текущее выделение видимых строк
        self._remember_grid_selection()
    
        q = normalize_spaces(self.var_filter.get() or "").lower()
        brig_tbn_sel = self._parse_selected_brigadier_tbn()
    
        filtered: List[Dict[str, Any]] = []
        for rec in self.model_rows_all:
            fio = normalize_spaces(rec.get("fio") or "")
            tbn = normalize_tbn(rec.get("tbn"))
    
            if brig_tbn_sel is not None:
                assigned_brig_tbn = normalize_tbn(self._brig_assign.get(tbn) or "")
                if brig_tbn_sel == "":
                    if assigned_brig_tbn:
                        continue
                else:
                    if assigned_brig_tbn != brig_tbn_sel:
                        continue
    
            if q:
                if q not in fio.lower() and q not in tbn.lower():
                    continue
    
            filtered.append(rec)
    
        self.model_rows = filtered
    
        self.grid.set_rows(self.model_rows)
    
        # После перестройки списка восстанавливаем выделение
        self._restore_grid_selection()
        self._recalc_object_total()

    def _recalc_row_totals_for_rec(self, rec: Dict[str, Any]):
        year, month = self.get_year_month()
        rec["hours"] = normalize_hours_list(rec.get("hours"), year, month)
        rec["_totals"] = calc_row_totals(rec["hours"], year, month)

    def _recalc_all_row_totals(self):
        year, month = self.get_year_month()
        for rec in self.model_rows_all:
            rec["hours"] = normalize_hours_list(rec.get("hours"), year, month)
            rec["_totals"] = calc_row_totals(rec["hours"], year, month)

    def _recalc_object_total(self):
        year, month = self.get_year_month()
        summary = calc_rows_summary(self.model_rows_all, year, month)
        txt = (
            f"Сотрудников: {summary['employees']}  |  "
            f"Дней: {summary['days']}  |  "
            f"Часов: {format_summary_value(summary['hours'])}  |  "
            f"Ночных: {format_summary_value(summary['night_hours'])}  |  "
            f"Пер. день: {format_summary_value(summary['ot_day'])}  |  "
            f"Пер. ночь: {format_summary_value(summary['ot_night'])}"
        )
        try:
            self.lbl_object_total.config(text=txt)
        except Exception:
            pass

    # --------------------------------------------------------
    # Изменения грида
    # --------------------------------------------------------

    def _warn_if_employee_has_time_in_other_timesheets(self, rec: Dict[str, Any], day_index: int):
        fio = normalize_spaces(rec.get("fio") or "")
        tbn = normalize_tbn(rec.get("tbn"))
    
        if not fio and not tbn:
            return
    
        hours_list = rec.get("hours") or []
        if not (0 <= day_index < len(hours_list)):
            return
    
        current_val = hours_list[day_index]
        if current_val is None or str(current_val).strip() == "":
            return
    
        year, month = self.get_year_month()
    
        try:
            conflicts = find_employee_day_conflicts(
                fio=fio,
                tbn=tbn,
                year=year,
                month=month,
                day_index=day_index,
                exclude_header_id=self._active_header_id,
            )
        except Exception:
            logger.exception("Ошибка проверки пересечения времени по другим табелям")
            return
    
        if not conflicts:
            return
    
        lines = []
        for item in conflicts[:10]:
            obj = normalize_spaces(item.get("object_addr") or "")
            oid = normalize_spaces(item.get("object_id") or "")
            dep = normalize_spaces(item.get("department") or "")
            val = item.get("value")
            uname = normalize_spaces(item.get("full_name") or item.get("username") or "")
    
            obj_part = f"[{oid}] {obj}" if oid and obj else (obj or oid or "Без объекта")
    
            line = f"• {obj_part}"
            if dep:
                line += f", {dep}"
            if val is not None and str(val).strip():
                line += f", время: {val}"
            if uname:
                line += f", пользователь: {uname}"
    
            lines.append(line)
    
        msg = (
            f"У сотрудника уже проставлено время в другом табеле "
            f"за {day_index + 1:02d}.{month:02d}.{year}.\n\n"
            f"Сотрудник: {fio}"
        )
        if tbn:
            msg += f" (таб.№ {tbn})"
    
        msg += "\n\nНайдено в табелях:\n" + "\n".join(lines)
    
        if len(conflicts) > 10:
            msg += f"\n... и ещё {len(conflicts) - 10}"
    
        messagebox.showwarning(
            "Пересечение по времени",
            msg,
            parent=self,
        )

    def _on_cell_changed(self, row_index: int, day_index: int):
        if self._is_day_locked(day_index):
            self._grid_refresh(rows_changed=False)
            return
    
        if 0 <= row_index < len(self.model_rows):
            rec = self.model_rows[row_index]
            self._recalc_row_totals_for_rec(rec)
    
            hours_list = rec.get("hours") or []
    
            if 0 <= day_index < len(hours_list):
                raw_value = hours_list[day_index]
    
                if raw_value is not None and str(raw_value).strip() != "":
                    self._warn_if_employee_has_time_in_other_timesheets(
                        rec,
                        day_index,
                    )
    
                parsed = parse_timesheet_cell(raw_value)
    
                if parsed.suspicious:
                    parsed_str = (
                        f"{parsed.total_hours:.2f}"
                        if parsed.total_hours is not None
                        else "?"
                    )
                    fio = rec.get("fio", "")
    
                    messagebox.showwarning(
                        "⚠️ Подозрительное значение",
                        f"Сотрудник: {fio}\n"
                        f"День: {day_index + 1}\n"
                        f"Значение: '{raw_value}' → "
                        f"{parsed_str} часов\n\n"
                        f"В сутках максимум {MAX_HOURS_PER_DAY} часов.\n"
                        f"Возможно, пропущена точка/запятая?\n"
                        f"(например: 825 → 8.25)",
                        parent=self,
                    )
    
        self._grid_refresh(rows_changed=False)
        self._recalc_object_total()
        self._mark_dirty()
        self._schedule_auto_save()

    def _grid_delete_row(self, row_index: int):
        if self.read_only:
            return
    
        if self.lock_level > 0 and not self._can_edit_locked_timesheet():
            messagebox.showwarning(
                "Табель закрыт",
                "После закрытия периода нельзя удалять сотрудников.",
                parent=self,
            )
            return
        if not (0 <= row_index < len(self.model_rows)):
            return

        rec = self.model_rows[row_index]
        try:
            self.model_rows_all.remove(rec)
        except ValueError:
            return

        self._recalc_all_row_totals()
        self._apply_filter()
        self._mark_dirty()
        self._schedule_auto_save()

    def close_timesheet(self):
        if self._forced_read_only and not self._is_admin():
            messagebox.showwarning(
                "Закрытие табеля",
                "Табель открыт только для просмотра.",
                parent=self,
            )
            return
    
        if not self._active_header_id:
            if not self._save_all_internal(
                show_messages=True,
                is_auto=False,
            ):
                return
    
        if not self._active_header_id:
            messagebox.showwarning(
                "Закрытие табеля",
                "Сначала сохраните табель.",
                parent=self,
            )
            return
    
        if self._dirty:
            if not self._save_all_internal(
                show_messages=True,
                is_auto=False,
            ):
                return
    
        if self.lock_level >= 2:
            messagebox.showinfo(
                "Закрытие табеля",
                "Табель уже закрыт полностью.",
                parent=self,
            )
            return
    
        dialog = tk.Toplevel(self)
        dialog.title("Закрытие табеля")
        dialog.transient(self.winfo_toplevel())
        dialog.grab_set()
        dialog.resizable(False, False)
    
        frame = tk.Frame(
            dialog,
            padx=20,
            pady=20,
        )
        frame.pack(fill="both", expand=True)
    
        tk.Label(
            frame,
            text="Выберите период, который нужно закрыть:",
            font=("Segoe UI", 10, "bold"),
        ).pack(anchor="w", pady=(0, 12))
    
        selected_level = tk.IntVar(value=2)
    
        rb_first_half = ttk.Radiobutton(
            frame,
            text="Первую половину месяца — дни 1–15",
            variable=selected_level,
            value=1,
        )
        rb_first_half.pack(anchor="w", pady=4)
    
        ttk.Radiobutton(
            frame,
            text="Весь месяц",
            variable=selected_level,
            value=2,
        ).pack(anchor="w", pady=4)
    
        if self.lock_level >= 1:
            rb_first_half.configure(state="disabled")
            selected_level.set(2)
    
        result = {"confirmed": False}
    
        def confirm():
            result["confirmed"] = True
            dialog.destroy()
    
        def cancel():
            dialog.destroy()
    
        buttons = tk.Frame(frame)
        buttons.pack(fill="x", pady=(16, 0))
    
        ttk.Button(
            buttons,
            text="Закрыть",
            command=confirm,
        ).pack(side="right", padx=(8, 0))
    
        ttk.Button(
            buttons,
            text="Отмена",
            command=cancel,
        ).pack(side="right")
    
        dialog.protocol("WM_DELETE_WINDOW", cancel)
        self.wait_window(dialog)
    
        if not result["confirmed"]:
            return
    
        new_level = int(selected_level.get())
    
        if new_level <= self.lock_level:
            messagebox.showwarning(
                "Закрытие табеля",
                "Выбранный период уже закрыт.",
                parent=self,
            )
            return
    
        try:
            current_user_id = self._actual_current_user_id()
    
            if not current_user_id:
                raise RuntimeError(
                    "Не удалось определить текущего пользователя."
                )
    
            updated = set_timesheet_lock(
                header_id=int(self._active_header_id),
                lock_level=new_level,
                locked_by=current_user_id,
            )
    
            self.lock_level = int(
                updated.get("lock_level") or new_level
            )
            self.locked_at = updated.get("locked_at")
            self.locked_by = updated.get("locked_by")
    
            self._capture_locked_hours_snapshot()
            self._apply_lock_state()
    
            messagebox.showinfo(
                "Закрытие табеля",
                "Табель успешно закрыт.",
                parent=self,
            )
    
        except Exception as exc:
            logger.exception("Ошибка закрытия табеля")
    
            messagebox.showerror(
                "Закрытие табеля",
                f"Не удалось закрыть табель:\n{exc}",
                parent=self,
            )

    def unlock_timesheet(self):
        if not self._is_admin():
            messagebox.showwarning(
                "Разблокировка",
                "Разблокировать табель может только администратор.",
                parent=self,
            )
            return
    
        if not self._active_header_id:
            messagebox.showwarning(
                "Разблокировка",
                "Сначала сохраните табель.",
                parent=self,
            )
            return
    
        if self.lock_level == 0:
            messagebox.showinfo(
                "Разблокировка",
                "Табель уже открыт.",
                parent=self,
            )
            return
    
        if not messagebox.askyesno(
            "Разблокировка",
            "Полностью открыть табель для редактирования?",
            parent=self,
        ):
            return
    
        try:
            unlock_timesheet(
                header_id=int(self._active_header_id)
            )
    
            self.lock_level = 0
            self.locked_at = None
            self.locked_by = None
            self._locked_hours_snapshot.clear()
    
            self._apply_lock_state()
    
            messagebox.showinfo(
                "Разблокировка",
                "Табель снова доступен для редактирования.",
                parent=self,
            )
    
        except Exception as exc:
            logger.exception("Ошибка разблокировки табеля")
    
            messagebox.showerror(
                "Разблокировка",
                f"Не удалось разблокировать табель:\n{exc}",
                parent=self,
            )

    # --------------------------------------------------------
    # Операции с сотрудниками / часами
    # --------------------------------------------------------

    def _is_blank_timesheet_cell(self, value: Any) -> bool:
        return value is None or str(value).strip() == ""

    def _get_schedule_entry_for_day(
        self,
        schedule_map: Dict[Any, Any],
        year: int,
        month: int,
        day: int,
    ) -> Any:
        """
        Пытается достать запись графика на конкретный день.

        Поддерживаем разные возможные форматы ключей:
        - 1, 2, 3 ...
        - "1", "01"
        - date(year, month, day)
        - "YYYY-MM-DD"
        """
        work_date = date(year, month, day)

        keys = (
            day,
            str(day),
            f"{day:02d}",
            work_date,
            work_date.isoformat(),
        )

        for key in keys:
            if key in schedule_map:
                return schedule_map[key]

        return None

    def _parse_schedule_hours_value(self, value: Any) -> Optional[float]:
        """
        Преобразует значение часов из графика в float.

        planned_hours в БД numeric, но из разных слоёв приложения может прийти:
        - int
        - float
        - Decimal
        - str: "8", "8.00", "8,00"
        """
        if value is None:
            return None

        if isinstance(value, bool):
            return None

        if isinstance(value, (int, float)):
            hours = float(value)
            return hours if hours > 0 else None

        raw = normalize_spaces(str(value))
        if not raw:
            return None

        try:
            hours = float(raw.replace(",", "."))
            return hours if hours > 0 else None
        except Exception:
            return None

    def _schedule_entry_to_cell_value(self, entry: Any) -> Optional[str]:
        """
        Преобразует запись дня графика в значение ячейки табеля.

        Возвращает:
        - строку часов, например "8";
        - None, если день не рабочий или часов нет.
        """
        if entry is None:
            return None

        # Основной ожидаемый формат:
        # {
        #     "is_workday": True/False,
        #     "planned_hours": 8,
        #     "raw_value": "8"
        # }
        if isinstance(entry, dict):
            is_workday = entry.get("is_workday")

            if is_workday is False:
                return None

            planned_hours = entry.get("planned_hours")

            if planned_hours is None:
                planned_hours = entry.get("hours")

            if planned_hours is None:
                planned_hours = entry.get("value")

            if planned_hours is None:
                planned_hours = entry.get("raw_value")

            hours = self._parse_schedule_hours_value(planned_hours)

            if hours is None:
                return None

            if is_workday is False:
                return None

            return format_hours_for_cell(hours)

        # Если вдруг get_schedule_days_map вернул просто число часов
        hours = self._parse_schedule_hours_value(entry)
        if hours is None:
            return None

        return format_hours_for_cell(hours)

    def fill_timesheet_by_schedules(self):
        """
        Автоматически заполняет текущий табель по рабочим графикам сотрудников
        с учётом hire_date и dismissal_date из employees.
        """
        if self.read_only:
            return
        if self.lock_level > 0 and not self._can_edit_locked_timesheet():
            messagebox.showwarning(
                "Табель закрыт",
                "Эта массовая операция недоступна после закрытия периода.",
                parent=self,
            )
            return

        if not callable(get_schedule_days_map):
            messagebox.showerror(
                "Заполнить табель",
                "Модуль графиков недоступен: не удалось импортировать get_schedule_days_map.",
                parent=self,
            )
            return

        if not self.model_rows_all:
            messagebox.showinfo(
                "Заполнить табель",
                "В табеле нет сотрудников.\n\nСначала добавьте сотрудников в табель.",
                parent=self,
            )
            return

        year, month = self.get_year_month()
        days_in_month = month_days(year, month)

        answer = messagebox.askyesnocancel(
            "Заполнить табель",
            "Заполнить табель по рабочим графикам сотрудников?\n\n"
            "Да — перезаписать все дни по графику.\n"
            "Нет — заполнить только пустые ячейки.\n"
            "Отмена — ничего не делать.\n\n"
            "Даты приёма и увольнения будут учтены:\n"
            "• до даты приёма часы не ставятся;\n"
            "• после даты увольнения часы не ставятся.\n\n"
            "Важно: при перезаписи выходные дни и дни вне периода работы будут очищены.",
            parent=self,
        )

        if answer is None:
            return

        overwrite = bool(answer)

        changed_cells = 0
        changed_rows = 0
        skipped_busy_cells = 0
        skipped_outside_employment_cells = 0

        missing_schedule_rows: List[str] = []
        missing_calendar_rows: List[str] = []
        employment_limited_rows: set[str] = set()

        self._show_schedule_progress(
            text="Заполняется табель по графикам...",
            maximum=len(self.model_rows_all),
        )
        self.update_idletasks()

        try:
            for idx, rec in enumerate(self.model_rows_all, start=1):
                fio = normalize_spaces(rec.get("fio") or "")
                tbn = normalize_tbn(rec.get("tbn"))
                employee_label = self._format_employee_label(fio, tbn)

                employment = self._get_employee_employment_period(fio, tbn)

                schedule_name = normalize_spaces(rec.get("work_schedule") or "")

                if not schedule_name:
                    schedule_name = self._get_employee_work_schedule(fio, tbn)
                    rec["work_schedule"] = schedule_name

                if not schedule_name:
                    missing_schedule_rows.append(employee_label)
                    self._update_schedule_progress(
                        idx,
                        len(self.model_rows_all),
                        text="Заполняется табель",
                    )
                    continue

                schedule_map = self._build_schedule_days_map_for_row(rec, year, month)

                if not schedule_map:
                    missing_calendar_rows.append(f"{employee_label} — {schedule_name}")
                    self._update_schedule_progress(
                        idx,
                        len(self.model_rows_all),
                        text="Заполняется табель",
                    )
                    continue

                hours = normalize_hours_list(rec.get("hours"), year, month)
                row_changed = False

                for day in range(1, days_in_month + 1):
                    day_idx = day - 1
                    work_date = date(year, month, day)

                    old_value = hours[day_idx] if day_idx < len(hours) else None

                    # Главное новое условие:
                    # если сотрудник ещё не принят или уже уволен — часы не ставим.
                    if not self._is_employee_active_on_date(employment, work_date):
                        skipped_outside_employment_cells += 1
                        employment_limited_rows.add(employee_label)

                        # В режиме перезаписи очищаем старое значение,
                        # чтобы после увольнения/до приёма не остались часы.
                        if overwrite and not self._is_blank_timesheet_cell(old_value):
                            hours[day_idx] = None
                            changed_cells += 1
                            row_changed = True

                        continue

                    entry = self._get_schedule_entry_for_day(schedule_map, year, month, day)
                    new_value = self._schedule_entry_to_cell_value(entry)

                    if overwrite:
                        if old_value != new_value:
                            hours[day_idx] = new_value
                            changed_cells += 1
                            row_changed = True
                    else:
                        # В режиме "только пустые" не очищаем выходные
                        # и не трогаем вручную заполненные ячейки.
                        if new_value is None:
                            continue

                        if self._is_blank_timesheet_cell(old_value):
                            hours[day_idx] = new_value
                            changed_cells += 1
                            row_changed = True
                        else:
                            skipped_busy_cells += 1

                rec["hours"] = normalize_hours_list(hours, year, month)
                rec["_totals"] = calc_row_totals(rec["hours"], year, month)

                if bool(self.var_show_schedule.get()):
                    rec["schedule_days_map"] = schedule_map

                if row_changed:
                    changed_rows += 1

                self._update_schedule_progress(
                    idx,
                    len(self.model_rows_all),
                    text="Заполняется табель",
                )

        finally:
            self._close_schedule_progress()

        self._recalc_all_row_totals()
        self._apply_filter()

        if changed_cells > 0:
            self._mark_dirty()
            self._schedule_auto_save()

        msg_parts = [
            "Заполнение завершено.",
            "",
            f"Изменено строк: {changed_rows}",
            f"Изменено ячеек: {changed_cells}",
        ]

        if not overwrite:
            msg_parts.append(f"Пропущено заполненных ячеек: {skipped_busy_cells}")

        if skipped_outside_employment_cells:
            msg_parts.append(
                f"Не заполнено ячеек вне периода работы сотрудника: {skipped_outside_employment_cells}"
            )

        if employment_limited_rows:
            msg_parts.append("")
            msg_parts.append(f"Сотрудники с ограничением по дате приёма/увольнения: {len(employment_limited_rows)}")
            for item in sorted(employment_limited_rows)[:10]:
                msg_parts.append(f"• {item}")
            if len(employment_limited_rows) > 10:
                msg_parts.append(f"... и ещё {len(employment_limited_rows) - 10}")

        if missing_schedule_rows:
            msg_parts.append("")
            msg_parts.append(f"Сотрудников без указанного графика: {len(missing_schedule_rows)}")
            for item in missing_schedule_rows[:10]:
                msg_parts.append(f"• {item}")
            if len(missing_schedule_rows) > 10:
                msg_parts.append(f"... и ещё {len(missing_schedule_rows) - 10}")

        if missing_calendar_rows:
            msg_parts.append("")
            msg_parts.append(f"Не найдены данные графика за {month:02d}.{year}: {len(missing_calendar_rows)}")
            for item in missing_calendar_rows[:10]:
                msg_parts.append(f"• {item}")
            if len(missing_calendar_rows) > 10:
                msg_parts.append(f"... и ещё {len(missing_calendar_rows) - 10}")

        messagebox.showinfo(
            "Заполнить табель",
            "\n".join(msg_parts),
            parent=self,
        )

    def _employee_employment_cache_key(self, fio: str, tbn: str) -> str:
        fio_norm = normalize_spaces(fio or "").lower()
        tbn_norm = normalize_tbn(tbn)
        return f"{tbn_norm}|{fio_norm}"

    def _normalize_db_date(self, value: Any) -> Optional[date]:
        if value is None:
            return None

        if isinstance(value, date) and not isinstance(value, datetime):
            return value

        if isinstance(value, datetime):
            return value.date()

        try:
            return datetime.strptime(str(value), "%Y-%m-%d").date()
        except Exception:
            return None

    def _get_employee_employment_period(self, fio: str, tbn: str) -> dict[str, Any]:
        """
        Возвращает даты приёма/увольнения сотрудника из employees.

        Формат результата:
        {
            "hire_date": date | None,
            "dismissal_date": date | None,
            "is_fired": bool,
            "found": bool,
        }
        """
        key = self._employee_employment_cache_key(fio, tbn)

        if key in self._employment_period_cache:
            return self._employment_period_cache[key]

        fio_norm = normalize_spaces(fio or "")
        tbn_norm = normalize_tbn(tbn)
        dep_norm = normalize_spaces(self.cmb_department.get() or "")

        default_result = {
            "hire_date": None,
            "dismissal_date": None,
            "is_fired": False,
            "found": False,
        }

        if not fio_norm and not tbn_norm:
            self._employment_period_cache[key] = default_result
            return default_result

        try:
            with db_cursor(dict_rows=True) as (_conn, cur):
                if tbn_norm:
                    cur.execute(
                        """
                        SELECT
                            e.hire_date,
                            e.dismissal_date,
                            e.is_fired
                        FROM employees e
                        WHERE btrim(COALESCE(e.tbn, '')) = %s
                        ORDER BY e.id
                        LIMIT 1
                        """,
                        (tbn_norm,),
                    )
                else:
                    if dep_norm and dep_norm != "Все":
                        cur.execute(
                            """
                            SELECT
                                e.hire_date,
                                e.dismissal_date,
                                e.is_fired
                            FROM employees e
                            LEFT JOIN departments d ON d.id = e.department_id
                            WHERE regexp_replace(btrim(e.fio), '\\s+', ' ', 'g') = %s
                              AND regexp_replace(btrim(COALESCE(d.name, '')), '\\s+', ' ', 'g') = %s
                            ORDER BY e.id
                            LIMIT 1
                            """,
                            (fio_norm, dep_norm),
                        )
                    else:
                        cur.execute(
                            """
                            SELECT
                                e.hire_date,
                                e.dismissal_date,
                                e.is_fired
                            FROM employees e
                            WHERE regexp_replace(btrim(e.fio), '\\s+', ' ', 'g') = %s
                            ORDER BY e.id
                            LIMIT 1
                            """,
                            (fio_norm,),
                        )

                row = cur.fetchone()

            if not row:
                self._employment_period_cache[key] = default_result
                return default_result

            result = {
                "hire_date": self._normalize_db_date(row.get("hire_date")),
                "dismissal_date": self._normalize_db_date(row.get("dismissal_date")),
                "is_fired": bool(row.get("is_fired")),
                "found": True,
            }

            self._employment_period_cache[key] = result
            return result

        except Exception:
            logger.exception(
                "Не удалось получить даты приёма/увольнения сотрудника: %s, таб.№ %s",
                fio_norm,
                tbn_norm,
            )
            self._employment_period_cache[key] = default_result
            return default_result

    def _is_employee_active_on_date(
        self,
        employment: dict[str, Any],
        work_date: date,
    ) -> bool:
        """
        Проверяет, можно ли заполнять сотруднику день work_date.

        Правило:
        - до hire_date не заполняем;
        - после dismissal_date не заполняем;
        - сам день dismissal_date считаем допустимым.
        """
        hire_date = employment.get("hire_date")
        dismissal_date = employment.get("dismissal_date")

        if hire_date and work_date < hire_date:
            return False

        if dismissal_date and work_date > dismissal_date:
            return False

        return True

    def _format_employee_label(self, fio: str, tbn: str) -> str:
        fio_norm = normalize_spaces(fio or "")
        tbn_norm = normalize_tbn(tbn)

        if fio_norm and tbn_norm:
            return f"{fio_norm} таб.№ {tbn_norm}"

        return fio_norm or tbn_norm or "Без ФИО"
    
    def add_row(self):
        if self.read_only:
            return
        messagebox.showinfo(
            "Объектный табель",
            "Ручное добавление сотрудника отключено.\nИспользуйте добавление из подразделения.",
            parent=self,
        )

    def add_department_all(self):
        if self.read_only:
            return
        if self.lock_level > 0 and not self._can_edit_locked_timesheet():
            messagebox.showwarning(
                "Табель закрыт",
                "После закрытия периода нельзя изменять состав сотрудников.",
                parent=self,
            )
            return

        dep_sel = normalize_spaces(self.cmb_department.get() or "Все")
        if dep_sel == "Все":
            candidates = list(self.employees)
            if not candidates:
                messagebox.showinfo("Объектный табель", "Справочник сотрудников пуст.", parent=self)
                return
            if not messagebox.askyesno(
                "Добавить всех",
                f"Добавить в табель всех сотрудников ({len(candidates)})?",
                parent=self,
            ):
                return
        else:
            candidates = [e for e in self.employees if normalize_spaces(e[3]) == dep_sel]
            if not candidates:
                messagebox.showinfo("Объектный табель", f"В подразделении «{dep_sel}» нет сотрудников.", parent=self)
                return

        existing = {make_row_key(r.get("fio", ""), r.get("tbn", "")) for r in self.model_rows_all}
        added_count = 0

        dlg = BatchAddDialog(self, total=len(candidates), title="Добавление сотрудников")

        def process_batch():
            nonlocal added_count
            try:
                for fio, tbn, _pos, _dep, work_schedule in candidates:
                    if dlg.cancelled:
                        break
                    key = make_row_key(fio, tbn)
                    if key not in existing:
                        new_rec = {
                            "fio": fio,
                            "tbn": tbn,
                            "hours": [None] * 31,
                            "work_schedule": work_schedule or "",
                        }
                        self._apply_schedule_maps_to_rows([new_rec])
                        self.model_rows_all.append(new_rec)
                        existing.add(key)
                        added_count += 1
                    dlg.step()
            finally:
                dlg.close()

            self._recalc_all_row_totals()
            self._apply_filter()
            if added_count > 0:
                self._mark_dirty()
                self._schedule_auto_save()
                messagebox.showinfo("Объектный табель", f"Добавлено новых сотрудников: {added_count}", parent=self)
            else:
                messagebox.showinfo("Объектный табель", "Все сотрудники уже есть в списке.", parent=self)

        self.after(50, process_batch)

    def add_department_partial(self):
        if self.read_only:
            return

        if self.lock_level > 0 and not self._can_edit_locked_timesheet():
            messagebox.showwarning(
                "Табель закрыт",
                "После закрытия периода нельзя изменять состав сотрудников.",
                parent=self,
            )
            return

        dep_sel = normalize_spaces(self.cmb_department.get() or "Все")
        if not self.employees:
            messagebox.showinfo("Объектный табель", "Справочник сотрудников пуст.", parent=self)
            return

        dlg = SelectEmployeesDialog(self, self.employees, dep_sel)
        self.wait_window(dlg)

        if dlg.result is None:
            return

        selected_emps = dlg.result
        if not selected_emps:
            return

        existing = {make_row_key(r.get("fio", ""), r.get("tbn", "")) for r in self.model_rows_all}
        added_count = 0

        for emp in selected_emps:
            fio = normalize_spaces(emp[0] if len(emp) > 0 else "")
            tbn = normalize_tbn(emp[1] if len(emp) > 1 else "")
            work_schedule = normalize_spaces(emp[4] if len(emp) > 4 else self._get_employee_work_schedule(fio, tbn))

            key = make_row_key(fio, tbn)
            if key in existing:
                continue

            new_rec = {
                "fio": fio,
                "tbn": tbn,
                "hours": [None] * 31,
                "work_schedule": work_schedule or "",
            }
            self._apply_schedule_maps_to_rows([new_rec])
            self.model_rows_all.append(new_rec)
            existing.add(key)
            added_count += 1

        self._recalc_all_row_totals()
        self._apply_filter()

        if added_count > 0:
            self._mark_dirty()
            self._schedule_auto_save()
            messagebox.showinfo("Объектный табель", f"Добавлено сотрудников: {added_count}", parent=self)
        else:
            messagebox.showinfo("Объектный табель", "Все выбранные сотрудники уже есть в табеле.", parent=self)

    def clear_selection(self):
        self._selected_row_keys.clear()
        if hasattr(self, "grid"):
            try:
                self.grid.set_selected_indices(set())
            except Exception:
                pass
        self._update_selected_count()

    def fill_time_selected(self):
        if self.read_only:
            return
    
        if not self.model_rows_all:
            messagebox.showinfo(
                "Время для выделенных",
                "Список сотрудников пуст.",
                parent=self,
            )
            return
    
        self._remember_grid_selection()
    
        selected_keys = set(self._selected_row_keys)
    
        if not selected_keys:
            messagebox.showinfo(
                "Время для выделенных",
                "Не выбрано ни одного сотрудника.",
                parent=self,
            )
            return
    
        year, month = self.get_year_month()
    
        dlg = TimeForSelectedDialog(
            self,
            month_days(year, month),
        )
    
        if dlg.result is None:
            return
    
        day_from = int(dlg.result["from"])
        day_to = int(dlg.result["to"])
        value = dlg.result["value"]
    
        editable_day_indexes = [
            day - 1
            for day in range(day_from, day_to + 1)
            if not self._is_day_locked(day - 1)
        ]
    
        skipped_days = (
            day_to - day_from + 1
            - len(editable_day_indexes)
        )
    
        if not editable_day_indexes:
            messagebox.showwarning(
                "Табель закрыт",
                "Все выбранные дни закрыты для редактирования.",
                parent=self,
            )
            return
    
        changed_count = 0
    
        for rec in self.model_rows_all:
            if self._row_key(rec) not in selected_keys:
                continue
    
            hours_list = normalize_hours_list(
                rec.get("hours"),
                year,
                month,
            )
    
            row_changed = False
    
            for day_index in editable_day_indexes:
                if hours_list[day_index] != value:
                    hours_list[day_index] = value
                    row_changed = True
    
            if row_changed:
                rec["hours"] = hours_list
                self._recalc_row_totals_for_rec(rec)
                changed_count += 1
    
        self._apply_filter()
    
        if changed_count > 0:
            self._mark_dirty()
            self._schedule_auto_save()
    
        message = f"Изменено сотрудников: {changed_count}."
    
        if skipped_days > 0:
            message += f"\nПропущено закрытых дней: {skipped_days}."
    
        messagebox.showinfo(
            "Время для выделенных",
            message,
            parent=self,
        )

    def fill_hours_all(self):
        if self.read_only:
            return
    
        if not self.model_rows_all:
            messagebox.showinfo(
                "Проставить часы",
                "Список сотрудников пуст.",
                parent=self,
            )
            return
    
        year, month = self.get_year_month()
        max_day = month_days(year, month)
    
        dlg = HoursFillDialog(self, max_day)
    
        if not dlg.result:
            return
    
        day = dlg.result["day"]
    
        if not (1 <= day <= max_day):
            messagebox.showwarning(
                "Проставить часы",
                f"В этом месяце нет дня №{day}.",
                parent=self,
            )
            return
    
        day_idx = day - 1
    
        if self._is_day_locked(day_idx):
            messagebox.showwarning(
                "Табель закрыт",
                f"День {day} закрыт для редактирования.",
                parent=self,
            )
            return
    
        is_clear = bool(dlg.result.get("clear", False))
    
        hours_val_str = (
            None
            if is_clear
            else format_hours_for_cell(
                float(dlg.result["hours"])
            )
        )
    
        for rec in self.model_rows_all:
            hours = normalize_hours_list(
                rec.get("hours"),
                year,
                month,
            )
    
            hours[day_idx] = hours_val_str
            rec["hours"] = hours
            rec["_totals"] = calc_row_totals(
                hours,
                year,
                month,
            )
    
        self._apply_filter()
        self._mark_dirty()
        self._schedule_auto_save()
    
        if is_clear:
            messagebox.showinfo(
                "Проставить часы",
                f"День {day} очищен у всех сотрудников.",
                parent=self,
            )
        else:
            messagebox.showinfo(
                "Проставить часы",
                f"Часы '{hours_val_str}' проставлены "
                f"в день {day} всем сотрудникам.",
                parent=self,
            )

    def clear_all_rows(self):
        if self.read_only or not self.model_rows_all:
            return
    
        if not messagebox.askyesno(
            "Очистка табеля",
            "Очистить часы во всех доступных днях?\n\n"
            "Закрытые дни изменены не будут.",
            parent=self,
        ):
            return
    
        year, month = self.get_year_month()
        changed_cells = 0
    
        for rec in self.model_rows_all:
            hours = normalize_hours_list(
                rec.get("hours"),
                year,
                month,
            )
    
            for day_index in range(len(hours)):
                if self._is_day_locked(day_index):
                    continue
    
                if not self._is_blank_timesheet_cell(hours[day_index]):
                    hours[day_index] = None
                    changed_cells += 1
    
            rec["hours"] = hours
            rec["_totals"] = calc_row_totals(
                hours,
                year,
                month,
            )
    
        self._apply_filter()
    
        if changed_cells > 0:
            self._mark_dirty()
            self._schedule_auto_save()
    
        messagebox.showinfo(
            "Очистка",
            f"Очищено ячеек: {changed_cells}.",
            parent=self,
        )

    # --------------------------------------------------------
    # Импорт СКУД
    # --------------------------------------------------------

    def _choose_skud_format(self) -> Optional[str]:
        """
        Показывает выбор формата СКУД.

        Возвращает:
            "school" — формат СКУД школ
            "valday" — формат СКУД Валдай
            None — отмена
        """
        dialog = tk.Toplevel(self)
        dialog.title("Выбор формата СКУД")
        dialog.transient(self.winfo_toplevel())
        dialog.grab_set()
        dialog.resizable(False, False)

        result = {
            "format": None,
        }

        frame = tk.Frame(
            dialog,
            bg="#ffffff",
            padx=22,
            pady=18,
        )
        frame.pack(fill="both", expand=True)

        tk.Label(
            frame,
            text="Выберите формат выгрузки:",
            font=("Segoe UI", 10, "bold"),
            bg="#ffffff",
            fg="#1f2937",
        ).pack(anchor="w", pady=(0, 12))

        selected_format = tk.StringVar(
            value="school"
        )

        ttk.Radiobutton(
            frame,
            text="СКУД школ",
            variable=selected_format,
            value="school",
        ).pack(anchor="w", pady=4)

        ttk.Radiobutton(
            frame,
            text="СКУД Валдай",
            variable=selected_format,
            value="valday",
        ).pack(anchor="w", pady=4)

        buttons = tk.Frame(
            frame,
            bg="#ffffff",
        )
        buttons.pack(
            fill="x",
            pady=(16, 0),
        )

        def confirm():
            result["format"] = selected_format.get()
            dialog.destroy()

        def cancel():
            result["format"] = None
            dialog.destroy()

        ttk.Button(
            buttons,
            text="Продолжить",
            command=confirm,
        ).pack(side="right", padx=(8, 0))

        ttk.Button(
            buttons,
            text="Отмена",
            command=cancel,
        ).pack(side="right")

        dialog.protocol(
            "WM_DELETE_WINDOW",
            cancel,
        )

        dialog.update_idletasks()

        parent = self.winfo_toplevel()

        try:
            x = parent.winfo_rootx() + (
                parent.winfo_width() - dialog.winfo_width()
            ) // 2

            y = parent.winfo_rooty() + (
                parent.winfo_height() - dialog.winfo_height()
            ) // 2

            dialog.geometry(f"+{max(x, 0)}+{max(y, 0)}")
        except Exception:
            pass

        self.wait_window(dialog)

        return result["format"]
    
    def _import_from_skud_school(self):
        if self.read_only:
            return

        current_dep = normalize_spaces(self.cmb_department.get() or "")
        if current_dep == "Все":
            messagebox.showwarning("СКУД", "Выберите конкретное подразделение (не 'Все').", parent=self)
            return

        year, month = self.get_year_month()
        dlg_date = SelectDateDialog(self, init_date=date(year, month, 1))
        selected_date = dlg_date.result
        if selected_date is None:
            return

        if not ensure_current_month_date(selected_date, year, month):
            messagebox.showwarning(
                "СКУД",
                f"Выбрана дата {selected_date.strftime('%d.%m.%Y')}, "
                f"но открыт табель за {month_name_ru(month)} {year}.\n"
                "Выберите дату из текущего месяца.",
                parent=self,
            )
            return

        path = filedialog.askopenfilename(
            parent=self,
            title="Выберите Excel-отчёт СКУД",
            filetypes=[("Excel", "*.xlsx"), ("Все", "*.*")],
        )
        if not path:
            return

        try:
            events = read_skud_events_from_xlsx(path)
            summary_by_skud_fio, problems = compute_day_summary_from_events(events, target_date=selected_date)

            if not summary_by_skud_fio and not problems:
                messagebox.showinfo("СКУД", "В отчёте нет событий с ФИО на выбранную дату.", parent=self)
                return

            candidates = sorted(self.allowed_fio_names) if self.allowed_fio_names else self.emp_names

            mapping_rows: List[Dict[str, Any]] = []
            for skud_fio, info in sorted(summary_by_skud_fio.items(), key=lambda x: x[0].lower()):
                best, score = best_fio_match_with_score(skud_fio, candidates)
                hours_val = info.get("hours_rounded")
                apply_default = bool(best) and (score >= 0.90) and isinstance(hours_val, int) and hours_val > 0

                mapping_rows.append(
                    {
                        "skud_fio": skud_fio,
                        "matched_fio": best or "",
                        "score": score,
                        "hours_rounded": hours_val,
                        "minutes": info.get("minutes"),
                        "first_in": info.get("first_in"),
                        "last_out": info.get("last_out"),
                        "count_in": info.get("count_in"),
                        "count_out": info.get("count_out"),
                        "apply": apply_default,
                    }
                )

            dlg = SkudMappingReviewDialog(self, rows=mapping_rows, problems=problems)
            self.wait_window(dlg)
            if not dlg.result or not dlg.result.get("apply"):
                return

            chosen = dlg.result.get("rows") or []
            if not chosen:
                messagebox.showinfo("СКУД", "Ничего не выбрано для применения.", parent=self)
                return

            day_idx = selected_date.day - 1
            
            if self._is_day_locked(day_idx):
                messagebox.showwarning(
                    "Табель закрыт",
                    f"День {selected_date.day} закрыт для редактирования.",
                    parent=self,
                )
                return
            
            applied = 0
            added = 0
            skipped = 0
            ambiguous = 0

            for item in chosen:
                matched_fio = normalize_spaces(item.get("matched_fio") or "")
                if not matched_fio:
                    skipped += 1
                    continue

                hours_val = item.get("hours_rounded")
                if not isinstance(hours_val, int) or hours_val <= 0:
                    skipped += 1
                    continue

                rec = self._find_unique_row_by_fio(matched_fio)
                if rec is None:
                    emp = self._find_unique_employee_by_fio(matched_fio, current_dep)
                    if emp is None:
                        ambiguous += 1
                        continue
                    fio, tbn, _pos, _dep, work_schedule = emp
                    rec = {
                        "fio": fio,
                        "tbn": tbn or "",
                        "hours": [None] * 31,
                        "work_schedule": work_schedule or "",
                    }
                    self._apply_schedule_maps_to_rows([rec])
                    self.model_rows_all.append(rec)
                    added += 1

                hours = normalize_hours_list(rec.get("hours"), year, month)
                hours[day_idx] = format_hours_for_cell(hours_val)
                rec["hours"] = hours
                rec["_totals"] = calc_row_totals(hours, year, month)
                applied += 1

            self._apply_filter()
            if applied > 0 or added > 0:
                self._mark_dirty()
                self._schedule_auto_save()

            messagebox.showinfo(
                "СКУД",
                "Готово.\n"
                f"Применено строк: {applied}\n"
                f"Добавлено сотрудников: {added}\n"
                f"Проблем (нет входа/выхода / аномалии): {len(problems)}\n"
                f"Пропущено строк: {skipped}\n"
                f"Неоднозначных ФИО: {ambiguous}",
                parent=self,
            )

        except Exception as e:
            logger.exception("Ошибка импорта СКУД")
            messagebox.showerror("СКУД", f"Ошибка при загрузке СКУД:\n{e}", parent=self)

    def _import_from_skud_valday(self):
        """
        Импортирует часы из выгрузки СКУД Валдай.

        ID сотрудника из выгрузки сопоставляется с цифровой частью
        табельного номера сотрудника в базе.
        """
        if self.read_only:
            return

        current_dep = normalize_spaces(
            self.cmb_department.get() or ""
        )

        if current_dep == "Все":
            messagebox.showwarning(
                "СКУД Валдай",
                "Выберите конкретное подразделение (не 'Все').",
                parent=self,
            )
            return

        year, month = self.get_year_month()

        dlg_date = SelectDateDialog(
            self,
            init_date=date(year, month, 1),
        )

        selected_date = dlg_date.result

        if selected_date is None:
            return

        if not ensure_current_month_date(
            selected_date,
            year,
            month,
        ):
            messagebox.showwarning(
                "СКУД Валдай",
                f"Выбрана дата "
                f"{selected_date.strftime('%d.%m.%Y')}, "
                f"но открыт табель за "
                f"{month_name_ru(month)} {year}.\n"
                "Выберите дату из текущего месяца.",
                parent=self,
            )
            return

        path = filedialog.askopenfilename(
            parent=self,
            title="Выберите выгрузку СКУД Валдай",
            filetypes=[
                ("Excel", "*.xlsx"),
                ("Все файлы", "*.*"),
            ],
        )

        if not path:
            return

        try:
            events = read_valday_events_from_xlsx(path)

            summary_by_employee_id, problems = (
                compute_valday_day_summary(
                    events,
                    target_date=selected_date,
                )
            )

            if not summary_by_employee_id and not problems:
                messagebox.showinfo(
                    "СКУД Валдай",
                    "В отчёте нет событий за выбранную дату.",
                    parent=self,
                )
                return

            # ------------------------------------------------
            # Строим индекс сотрудников из текущего подразделения
            # ------------------------------------------------
            employees_by_skud_id: Dict[
                str,
                List[Tuple[str, str, str, str, str]],
            ] = {}

            for employee in self.employees:
                fio, tbn, position, department, schedule = employee

                if current_dep != "Все":
                    if normalize_spaces(department) != current_dep:
                        continue

                employee_id = normalize_skud_employee_id(tbn)

                if not employee_id:
                    continue

                employees_by_skud_id.setdefault(
                    employee_id,
                    [],
                ).append(employee)

            day_idx = selected_date.day - 1

            if self._is_day_locked(day_idx):
                messagebox.showwarning(
                    "Табель закрыт",
                    f"День {selected_date.day} закрыт "
                    "для редактирования.",
                    parent=self,
                )
                return

            # ------------------------------------------------
            # Формируем список найденных и проблемных сотрудников
            # ------------------------------------------------
            prepared_rows: List[Dict[str, Any]] = []

            for employee_id, info in sorted(
                summary_by_employee_id.items(),
                key=lambda item: (
                    str(item[0]),
                    str(item[1].get("fio") or "").lower(),
                ),
            ):
                candidates = employees_by_skud_id.get(
                    normalize_skud_employee_id(employee_id),
                    [],
                )

                matched_employee = None

                if len(candidates) == 1:
                    matched_employee = candidates[0]

                source_fio = normalize_spaces(
                    info.get("fio") or ""
                )

                if matched_employee:
                    matched_fio = normalize_spaces(
                        matched_employee[0]
                    )
                    matched_tbn = normalize_tbn(
                        matched_employee[1]
                    )
                    match_status = "Найден по ID"
                elif not candidates:
                    matched_fio = ""
                    matched_tbn = ""
                    match_status = "ID не найден в подразделении"
                else:
                    matched_fio = ""
                    matched_tbn = ""
                    match_status = (
                        f"Найдено совпадений: {len(candidates)}"
                    )

                first_in = info.get("first_in")
                last_out = info.get("last_out")

                first_in_text = (
                    first_in.strftime("%H:%M:%S")
                    if first_in
                    else "—"
                )

                last_out_text = (
                    last_out.strftime("%H:%M:%S")
                    if last_out
                    else "—"
                )

                prepared_rows.append(
                    {
                        "employee_id": employee_id,
                        "source_fio": source_fio,
                        "matched_fio": matched_fio,
                        "matched_tbn": matched_tbn,
                        "match_status": match_status,
                        "hours_rounded": info.get(
                            "hours_rounded",
                            0,
                        ),
                        "minutes": info.get(
                            "minutes",
                            0,
                        ),
                        "first_in": first_in_text,
                        "last_out": last_out_text,
                        "has_in": bool(
                            info.get("has_in")
                        ),
                        "has_out": bool(
                            info.get("has_out")
                        ),
                        "anomaly": bool(
                            info.get("anomaly")
                        ),
                    }
                )

            # ------------------------------------------------
            # Показываем пользователю найденные данные
            # ------------------------------------------------
            preview_lines: List[str] = []

            for item in prepared_rows[:30]:
                status = item["match_status"]
                fio = item["matched_fio"] or item["source_fio"] or "—"
                tbn = item["matched_tbn"] or "—"
                hours = item["hours_rounded"]

                preview_lines.append(
                    f"ID {item['employee_id']}: "
                    f"{fio}, таб.№ {tbn}, "
                    f"{item['first_in']}–{item['last_out']}, "
                    f"{hours} ч. — {status}"
                )

            if len(prepared_rows) > 30:
                preview_lines.append(
                    f"... и ещё "
                    f"{len(prepared_rows) - 30}"
                )

            warning_count = len(problems)

            message = (
                f"Дата: "
                f"{selected_date.strftime('%d.%m.%Y')}\n"
                f"Найдено сотрудников: "
                f"{len(prepared_rows)}\n"
                f"Проблемных записей: "
                f"{warning_count}\n\n"
            )

            if preview_lines:
                message += "\n".join(preview_lines)

            if not messagebox.askyesno(
                "Проверка СКУД Валдай",
                message
                + "\n\nПрименить найденные часы?",
                parent=self,
            ):
                return

            # ------------------------------------------------
            # Применяем часы к табелю
            # ------------------------------------------------
            applied = 0
            added = 0
            skipped = 0
            ambiguous = 0
            not_found = 0
            invalid_time = 0

            problem_ids = {
                normalize_skud_employee_id(
                    item.get("employee_id")
                )
                for item in problems
            }

            for item in prepared_rows:
                employee_id = normalize_skud_employee_id(
                    item.get("employee_id")
                )

                hours_value = item.get("hours_rounded")

                if (
                    not isinstance(hours_value, int)
                    or hours_value <= 0
                ):
                    invalid_time += 1
                    skipped += 1
                    continue

                candidates = employees_by_skud_id.get(
                    employee_id,
                    [],
                )

                if not candidates:
                    not_found += 1
                    skipped += 1
                    continue

                if len(candidates) != 1:
                    ambiguous += 1
                    skipped += 1
                    continue

                fio, tbn, _position, _department, schedule = (
                    candidates[0]
                )

                # Ищем существующую строку прежде всего по табельному
                # номеру, а затем по ФИО.
                tbn_norm = normalize_tbn(tbn)
                fio_norm = normalize_spaces(fio)

                rec = None

                for existing_rec in self.model_rows_all:
                    existing_tbn = normalize_tbn(
                        existing_rec.get("tbn")
                    )

                    if (
                        tbn_norm
                        and existing_tbn == tbn_norm
                    ):
                        rec = existing_rec
                        break

                if rec is None:
                    rec = self._find_unique_row_by_fio(
                        fio_norm
                    )

                if rec is None:
                    rec = {
                        "fio": fio_norm,
                        "tbn": tbn_norm,
                        "hours": [None] * 31,
                        "work_schedule": schedule or "",
                    }

                    self._apply_schedule_maps_to_rows(
                        [rec]
                    )

                    self.model_rows_all.append(rec)
                    added += 1

                hours = normalize_hours_list(
                    rec.get("hours"),
                    year,
                    month,
                )

                hours[day_idx] = format_hours_for_cell(
                    hours_value
                )

                rec["hours"] = hours
                rec["_totals"] = calc_row_totals(
                    hours,
                    year,
                    month,
                )

                applied += 1

            self._recalc_all_row_totals()
            self._apply_filter()

            if applied > 0 or added > 0:
                self._mark_dirty()
                self._schedule_auto_save()

            result_message = (
                "Импорт СКУД Валдай завершён.\n\n"
                f"Применено записей: {applied}\n"
                f"Добавлено сотрудников: {added}\n"
                f"Пропущено записей: {skipped}\n"
                f"ID не найдены: {not_found}\n"
                f"Неоднозначных ID: {ambiguous}\n"
                f"Некорректных/неполных времён: "
                f"{invalid_time}\n"
                f"Проблемных записей: {len(problem_ids)}"
            )

            messagebox.showinfo(
                "СКУД Валдай",
                result_message,
                parent=self,
            )

        except Exception as exc:
            logger.exception(
                "Ошибка импорта СКУД Валдай"
            )

            messagebox.showerror(
                "СКУД Валдай",
                f"Ошибка при загрузке выгрузки:\n{exc}",
                parent=self,
            )

    def import_from_skud(self):
        """
        Выбор формата и запуск соответствующего импорта.
        """
        if self.read_only:
            return

        selected_format = self._choose_skud_format()

        if selected_format == "school":
            self._import_from_skud_school()
            return

        if selected_format == "valday":
            self._import_from_skud_valday()
            return

    # --------------------------------------------------------
    # Импорт Excel / копирование
    # --------------------------------------------------------

    def _get_import_sheet(self, wb) -> Any:
        if "Табель" not in wb.sheetnames:
            raise RuntimeError("В файле не найден лист 'Табель'.")

        ws = wb["Табель"]
        if normalize_spaces(str(ws.cell(1, 1).value or "")) != "ID объекта":
            raise RuntimeError("Лист 'Табель' имеет неверный формат.")
        return ws

    def import_from_excel(self):
        if self.read_only:
            return

        if self.lock_level > 0 and not self._can_edit_locked_timesheet():
            messagebox.showwarning(
                "Табель закрыт",
                "Эта массовая операция недоступна после закрытия периода.",
                parent=self,
            )
            return

        addr = normalize_spaces(self.cmb_address.get() or "")
        oid = normalize_spaces(self.cmb_object_id.get() or "")
        year, month = self.get_year_month()
        current_dep = normalize_spaces(self.cmb_department.get() or "")

        if current_dep == "Все":
            messagebox.showwarning("Импорт", "Выберите конкретное подразделение (не 'Все').", parent=self)
            return

        if not addr and not oid:
            messagebox.showwarning("Импорт", "Укажите адрес/ID объекта и период.", parent=self)
            return

        path = filedialog.askopenfilename(
            parent=self,
            title="Выберите Excel-файл табеля",
            filetypes=[("Excel", "*.xlsx")],
        )
        if not path:
            return

        try:
            wb = load_workbook(path, data_only=True)
            ws = self._get_import_sheet(wb)

            imported: List[Dict[str, Any]] = []

            for r in range(2, ws.max_row + 1):
                row_month = int(ws.cell(r, 3).value or 0)
                row_year = int(ws.cell(r, 4).value or 0)
                if row_month != month or row_year != year:
                    continue

                row_oid = normalize_spaces(str(ws.cell(r, 1).value or ""))
                row_addr = normalize_spaces(str(ws.cell(r, 2).value or ""))
                row_dep = normalize_spaces(str(ws.cell(r, 7).value or ""))

                if oid:
                    if row_oid != oid:
                        continue
                else:
                    if row_addr != addr:
                        continue

                if row_dep != current_dep:
                    continue

                fio = normalize_spaces(str(ws.cell(r, 5).value or ""))
                tbn = normalize_tbn(ws.cell(r, 6).value)
                if not fio and not tbn:
                    continue

                hours_raw = [normalize_spaces(str(ws.cell(r, c).value or "")) or None for c in range(8, 8 + 31)]
                imported.append(
                    normalize_row_record(
                        {
                            "fio": fio,
                            "tbn": tbn,
                            "hours": hours_raw,
                            "work_schedule": self._get_employee_work_schedule(fio, tbn),
                        },
                        year,
                        month,
                    )
                )

            if not imported:
                messagebox.showinfo("Импорт", "Подходящих строк не найдено.", parent=self)
                return

            imported = deduplicate_timesheet_rows(imported, year, month)
            self._apply_schedule_maps_to_rows(imported)

            replace_mode = (
                messagebox.askyesno("Импорт", "Заменить текущий список?", parent=self)
                if self.model_rows_all
                else True
            )
            if replace_mode:
                self.model_rows_all.clear()
                self.clear_selection()

            existing = {make_row_key(r.get("fio", ""), r.get("tbn", "")) for r in self.model_rows_all}
            added = 0
            for rec in imported:
                key = make_row_key(rec.get("fio", ""), rec.get("tbn", ""))
                if key in existing:
                    continue
                self.model_rows_all.append(rec)
                existing.add(key)
                added += 1

            self._recalc_all_row_totals()
            self._apply_filter()
            self._mark_dirty()
            self._schedule_auto_save()

            messagebox.showinfo("Импорт", f"Импортировано {added} новых сотрудников.", parent=self)

        except Exception as e:
            logger.exception("Ошибка импорта табеля из Excel")
            messagebox.showerror("Импорт", f"Ошибка чтения файла:\n{e}", parent=self)

    def copy_from_month(self):
        if self.read_only:
            return
        if self.lock_level > 0 and not self._can_edit_locked_timesheet():
            messagebox.showwarning(
                "Табель закрыт",
                "Эта массовая операция недоступна после закрытия периода.",
                parent=self,
            )
            return

        addr = normalize_spaces(self.cmb_address.get() or "")
        oid = normalize_spaces(self.cmb_object_id.get() or "")
        current_dep = normalize_spaces(self.cmb_department.get() or "")

        if not addr and not oid:
            messagebox.showwarning("Копирование", "Укажите адрес/ID объекта.", parent=self)
            return

        if current_dep == "Все":
            messagebox.showwarning("Копирование", "Выберите конкретное подразделение (не 'Все').", parent=self)
            return

        user_id = self._safe_current_user_id()
        if not user_id:
            messagebox.showerror("Копирование", "Не удалось определить пользователя.", parent=self)
            return

        cy, cm = self.get_year_month()
        dlg = CopyFromDialog(self, init_year=cy if cm > 1 else cy - 1, init_month=cm - 1 if cm > 1 else 12)
        if not dlg.result:
            return

        src_y = dlg.result["year"]
        src_m = dlg.result["month"]
        with_hours = bool(dlg.result["with_hours"])
        mode = dlg.result["mode"]

        try:
            found_rows = load_timesheet_rows_for_copy_from_db(
                object_id=oid or None,
                object_addr=addr,
                department=None,
                year=src_y,
                month=src_m,
                user_id=user_id,
                with_hours=with_hours,
            )

            if not found_rows:
                messagebox.showinfo(
                    "Копирование",
                    "В БД не найден табель-источник для выбранного месяца/объекта/подразделения.\n"
                    "Проверьте, что в прошлом месяце табель был сохранён в БД.",
                    parent=self,
                )
                return

            current_year, current_month = self.get_year_month()
            for rec in found_rows:
                rec["work_schedule"] = self._get_employee_work_schedule(
                    rec.get("fio", ""),
                    rec.get("tbn", ""),
                )

            self._apply_schedule_maps_to_rows(found_rows)

            if mode == "replace":
                self.model_rows_all.clear()
                self.clear_selection()

            existing = {make_row_key(r.get("fio", ""), r.get("tbn", "")) for r in self.model_rows_all}
            added = 0
            for rec in found_rows:
                key = make_row_key(rec.get("fio", ""), rec.get("tbn", ""))
                if key in existing:
                    continue
                self.model_rows_all.append(rec)
                existing.add(key)
                added += 1

            self._recalc_all_row_totals()
            self._apply_filter()
            self._mark_dirty()
            self._schedule_auto_save()
            messagebox.showinfo("Копирование", f"Скопировано {added} сотрудников.", parent=self)

        except Exception as e:
            logger.exception("Ошибка копирования из месяца")
            messagebox.showerror("Копирование", f"Ошибка при копировании из БД:\n{e}", parent=self)

    def _get_brigadier_map_for_current_export(self) -> dict[str, str]:
        if self._active_header_id:
            try:
                return load_brigadiers_map_for_header(int(self._active_header_id))
            except Exception:
                logger.exception("Не удалось загрузить карту бригадиров для текущего header_id")

        result: dict[str, str] = {}
        dep = normalize_spaces(self.cmb_department.get() or "")
        if not dep or dep == "Все":
            return result

        try:
            if not self._brig_assign or not self._brig_names:
                self._reload_brigadier_filter_data()

            for emp_tbn, brig_tbn in self._brig_assign.items():
                emp_tbn_norm = normalize_tbn(emp_tbn)
                brig_tbn_norm = normalize_tbn(brig_tbn)
                if not emp_tbn_norm:
                    continue

                brig_fio = normalize_spaces(self._brig_names.get(brig_tbn_norm, "")) if brig_tbn_norm else ""
                result[emp_tbn_norm] = brig_fio
        except Exception:
            logger.exception("Не удалось собрать карту бригадиров для экспорта текущего табеля")

        return result

    def export_current_timesheet_to_excel(self):
        try:
            if hasattr(self, "grid"):
                self.grid.close_editor(commit=True)
        except Exception:
            pass
    
        year, month = self.get_year_month()
        addr = normalize_spaces(self.cmb_address.get() or "")
        oid = normalize_spaces(self.cmb_object_id.get() or "")
        dep = normalize_spaces(self.cmb_department.get() or "")
    
        if not self.model_rows_all:
            messagebox.showinfo("Выгрузка", "В табеле нет строк для выгрузки.", parent=self)
            return
    
        obj_part = oid or addr or "без_объекта"
        dep_part = dep or "без_подразделения"
    
        path = filedialog.asksaveasfilename(
            parent=self,
            title="Сохранить табель в Excel",
            defaultextension=".xlsx",
            initialfile=f"Табель_{safe_filename(obj_part)}_{safe_filename(dep_part)}_{year}_{month:02d}.xlsx",
            filetypes=[("Excel", "*.xlsx"), ("Все", "*.*")],
        )
        if not path:
            return
    
        try:
            wb = Workbook()
            ws = wb.active
            ws.title = "Табель"
    
            brig_map = self._get_brigadier_map_for_current_export()
    
            prepared_by = ""
            try:
                user = getattr(self.app_ref, "current_user", None) or {}
                prepared_by = normalize_spaces(user.get("full_name") or user.get("username") or "")
            except Exception:
                prepared_by = ""
    
            build_printable_timesheet_sheet(
                ws,
                year=year,
                month=month,
                object_addr=addr,
                object_id=oid,
                department=dep,
                rows=self.model_rows_all,
                brig_map=brig_map,
                prepared_by=prepared_by,
            )
    
            wb.save(path)
    
            messagebox.showinfo(
                "Выгрузка",
                f"Готово.\nСтрок: {len(self.model_rows_all)}\nФайл: {path}",
                parent=self,
            )
        except Exception as e:
            logger.exception("Ошибка выгрузки текущего табеля в Excel")
            messagebox.showerror("Выгрузка", f"Ошибка выгрузки:\n{e}", parent=self)

    # --------------------------------------------------------
    # Сохранение
    # --------------------------------------------------------

    def _current_file_path(self) -> Optional[Path]:
        addr = normalize_spaces(self.cmb_address.get() or "")
        oid = normalize_spaces(self.cmb_object_id.get() or "")
        dep = normalize_spaces(self.cmb_department.get() or "")
        if not addr and not oid:
            return None

        year, month = self.get_year_month()
        id_part = safe_filename(oid) if oid else safe_filename(addr)
        dep_part = safe_filename(dep) if dep and dep != "Все" else "ВсеПодразделения"
        return self.out_dir / f"Объектный_табель_{id_part}_{dep_part}_{year}_{month:02d}.xlsx"

    def _ensure_export_sheet(self, wb) -> Any:
        if "Табель" in wb.sheetnames:
            ws = wb["Табель"]
            hdr_first = normalize_spaces(str(ws.cell(1, 1).value or ""))
            if hdr_first == "ID объекта":
                return ws

            base = "Табель_OLD"
            i = 1
            new_name = base
            while new_name in wb.sheetnames:
                i += 1
                new_name = f"{base}{i}"
            ws.title = new_name

        ws2 = wb.create_sheet("Табель")
        hdr = (
            ["ID объекта", "Адрес", "Месяц", "Год", "ФИО", "Табельный №", "Подразделение"]
            + [str(i) for i in range(1, 32)]
            + ["Итого дней", "Итого часов по табелю", "В т.ч. ночных", "Переработка день", "Переработка ночь"]
        )
        ws2.append(hdr)
        ws2.column_dimensions["A"].width = 14
        ws2.column_dimensions["B"].width = 40
        ws2.column_dimensions["C"].width = 10
        ws2.column_dimensions["D"].width = 8
        ws2.column_dimensions["E"].width = 28
        ws2.column_dimensions["F"].width = 14
        ws2.column_dimensions["G"].width = 20
        for i in range(8, 8 + 31):
            ws2.column_dimensions[get_column_letter(i)].width = 6
        ws2.column_dimensions[get_column_letter(39)].width = 10
        ws2.column_dimensions[get_column_letter(40)].width = 18
        ws2.column_dimensions[get_column_letter(41)].width = 16
        ws2.column_dimensions[get_column_letter(42)].width = 14
        ws2.column_dimensions[get_column_letter(43)].width = 14
        ws2.freeze_panes = "A2"
        return ws2

    def _save_backup_excel(
        self,
        fpath: Path,
        object_id: str,
        object_addr: str,
        department: str,
        year: int,
        month: int,
    ):
        fpath.parent.mkdir(parents=True, exist_ok=True)

        wb = load_workbook(fpath) if fpath.exists() else Workbook()
        if "Sheet" in wb.sheetnames and len(wb.sheetnames) == 1:
            wb.remove(wb.active)

        ws = self._ensure_export_sheet(wb)

        oid_norm = normalize_spaces(object_id or "")
        addr_norm = normalize_spaces(object_addr or "")
        dep_norm = normalize_spaces(department or "")

        to_del = []
        for r in range(2, ws.max_row + 1):
            row_oid = normalize_spaces(str(ws.cell(r, 1).value or ""))
            row_addr = normalize_spaces(str(ws.cell(r, 2).value or ""))
            row_month = int(ws.cell(r, 3).value or 0)
            row_year = int(ws.cell(r, 4).value or 0)
            row_dep = normalize_spaces(str(ws.cell(r, 7).value or ""))

            if row_oid == oid_norm and row_addr == addr_norm and row_month == month and row_year == year and row_dep == dep_norm:
                to_del.append(r)

        for r in reversed(to_del):
            ws.delete_rows(r, 1)

        for rec in self.model_rows_all:
            fio = normalize_spaces(rec.get("fio") or "")
            tbn = normalize_tbn(rec.get("tbn"))
            hours_list = normalize_hours_list(rec.get("hours"), year, month)
            totals = calc_row_totals(hours_list, year, month)

            row_values = [oid_norm, addr_norm, month, year, fio, tbn, dep_norm] + hours_list + [
                totals["days"] or None,
                totals["hours"] or None,
                totals["night_hours"] or None,
                totals["ot_day"] or None,
                totals["ot_night"] or None,
            ]
            ws.append(row_values)

        temp_path: Optional[Path] = None
        try:
            with tempfile.NamedTemporaryFile(
                suffix=".xlsx",
                delete=False,
                dir=str(fpath.parent),
            ) as tmp:
                temp_path = Path(tmp.name)

            wb.save(temp_path)
            temp_path.replace(fpath)
        finally:
            if temp_path and temp_path.exists():
                try:
                    temp_path.unlink(missing_ok=True)
                except Exception:
                    pass

    def _save_all_internal(
        self,
        show_messages: bool,
        is_auto: bool = False,
    ) -> bool:
        if self.read_only and not self._can_edit_locked_timesheet():
            if show_messages:
                messagebox.showinfo(
                    "Объектный табель",
                    "Сохранение недоступно в режиме просмотра.",
                    parent=self,
                )
            return False
    
        # Защита от повторного входа.
        if self._saving:
            if show_messages:
                messagebox.showinfo(
                    "Сохранение",
                    "Сохранение уже выполняется. Подождите завершения.",
                    parent=self,
                )
    
            if is_auto:
                self._save_queued = True
    
            return False
    
        self._saving = True
        self._save_queued = False
    
        try:
            try:
                self.grid.close_editor(commit=True)
            except Exception:
                pass

            def fail(msg: str, level: str = "warning") -> bool:
                if show_messages:
                    if level == "error":
                        messagebox.showerror(
                            "Сохранение",
                            msg,
                            parent=self,
                        )
                    else:
                        messagebox.showwarning(
                            "Сохранение",
                            msg,
                            parent=self,
                        )
            
                if is_auto:
                    self._mark_save_error(
                        msg if len(msg) < 80 else "Ошибка авто‑сохранения"
                    )
            
                return False
            
            
            lock_refresh_error = self._refresh_lock_level_before_save()
            
            if lock_refresh_error:
                return fail(lock_refresh_error)
            
            
            lock_validation_error = self._validate_locked_hours_before_save()
            
            if lock_validation_error:
                return fail(lock_validation_error)
    
            object_addr = self.cmb_address.get().strip()
            object_id = self.cmb_object_id.get().strip()
            year, month = self.get_year_month()
            department = normalize_spaces(self.cmb_department.get() or "")

            if department == "Все":
                return fail("Для сохранения выберите конкретное подразделение.")

            user_id = self._safe_current_user_id()
            if not user_id:
                return fail("Не удалось определить пользователя.", level="error")

            self._sync_object_id_values_silent()
            
            # Забираем адрес заново после синхронизации (строго strip без normalize_spaces)
            object_addr = self.cmb_address.get().strip()
            object_id = self.cmb_object_id.get().strip()

            if not object_addr:
                return fail("Не задан адрес объекта. Выберите адрес из списка.")

            if self.address_options and object_addr not in self.address_options:
                self.cmb_object_id.set("")
                return fail("Адрес объекта введён вручную и не найден в справочнике.\nВыберите адрес из списка.")

            objects_for_addr = [
                (code.strip(), a.strip(), short_name)
                for (code, a, short_name) in self.objects_full
                if a and a.strip() == object_addr
            ]
            ids_for_addr = sorted({code for code, _, _ in objects_for_addr if code})
            if len(ids_for_addr) > 1 and not object_id:
                return fail("По выбранному адресу найдено несколько объектов.\nСначала выберите корректный ID объекта.")

            if object_id and ids_for_addr and object_id not in ids_for_addr:
                return fail("Выбранный ID объекта не соответствует адресу.\nИсправьте адрес или ID.")

            for rec in self.model_rows_all:
                rec["hours"] = normalize_hours_list(rec.get("hours"), year, month)
                rec["_totals"] = calc_row_totals(rec["hours"], year, month)

            validation_errors = validate_rows_before_save(self.model_rows_all, year, month)
            if validation_errors:
                preview = "\n".join(f"• {e}" for e in validation_errors[:15])
                if len(validation_errors) > 15:
                    preview += f"\n• ... и ещё {len(validation_errors) - 15}"
                return fail(f"Табель содержит ошибки:\n\n{preview}", level="error")

            suspicious = find_suspicious_cells(self.model_rows_all, year, month)
            if suspicious and not is_auto and show_messages:
                dlg = SuspiciousHoursWarningDialog(self, suspicious, context="сохранением")
                self.wait_window(dlg)
                if not dlg.result:
                    return False
            elif suspicious and is_auto:
                logger.warning(
                    "Авто‑сохранение: обнаружено %s подозрительных значений часов (> %s)",
                    len(suspicious),
                    MAX_HOURS_PER_DAY,
                )

            employees_for_check = []
            for rec in self.model_rows_all:
                fio = normalize_spaces(rec.get("fio") or "")
                tbn = normalize_tbn(rec.get("tbn"))
                if fio or tbn:
                    employees_for_check.append((fio, tbn))

            try:
                duplicates = find_duplicate_employees_for_timesheet(
                    object_id=object_id or None,
                    object_addr=object_addr,
                    department=department,
                    year=year,
                    month=month,
                    user_id=user_id,
                    employees=employees_for_check,
                )
            except Exception as e:
                logger.exception("Ошибка проверки дублей сотрудников между табелями")
                return fail(f"Ошибка при проверке дублей сотрудников:\n{e}", level="error")

            if duplicates:
                lines = []
                for d in duplicates[:20]:
                    emp_fio = d.get("fio") or ""
                    emp_tbn = d.get("tbn") or ""
                    uname = d.get("full_name") or d.get("username") or f"id={d.get('user_id')}"
                    lines.append(f"- {emp_fio} (таб.№ {emp_tbn}) — уже есть в табеле пользователя {uname}")

                msg = (
                    "Найдены сотрудники, которые уже есть в табелях других пользователей "
                    "по этому объекту/подразделению/месяцу:\n\n"
                    + "\n".join(lines)
                )
                if len(duplicates) > 20:
                    msg += f"\n\n... и ещё {len(duplicates) - 20}"
                msg += "\n\nСохранение отменено. Удалите этих сотрудников из табеля."
                return fail(msg)

            try:
                if self._active_header_id:
                    header_id = update_timesheet_header_by_id(
                        header_id=int(self._active_header_id),
                        object_id=object_id or None,
                        object_addr=object_addr,
                        department=department,
                        year=year,
                        month=month,
                        user_id=user_id,
                    )
                else:
                    header_id = upsert_timesheet_header(
                        object_id=object_id or None,
                        object_addr=object_addr,
                        department=department,
                        year=year,
                        month=month,
                        user_id=user_id,
                    )
                
                replace_timesheet_rows(
                    header_id,
                    self.model_rows_all,
                    year,
                    month,
                    audit_user_id=user_id,
                    audit_source="save",
                    audit_detail=None,
                )
                self._active_header_id = header_id
                self._load_lock_state()
                self._capture_locked_hours_snapshot()
            except Exception as e:
                logger.exception("Ошибка сохранения табеля в БД из-за сети или сбоя")
                err_msg = str(e)
                if "connection" in err_msg.lower() or "timeout" in err_msg.lower() or "closed" in err_msg.lower():
                    return fail("Сетевая ошибка: потеряна связь с сервером БД.\nПроверьте интернет-соединение или VPN.", level="error")
                return fail(f"Ошибка сохранения в БД:\n{e}", level="error")

            try:
                fpath = self._current_file_path()
                if fpath:
                    self._save_backup_excel(
                        fpath=fpath,
                        object_id=object_id,
                        object_addr=object_addr,
                        department=department,
                        year=year,
                        month=month,
                    )
            except Exception as e:
                logger.exception("Ошибка резервного сохранения в Excel")
                if show_messages:
                    messagebox.showwarning(
                        "Сохранение",
                        f"В БД табель сохранён, но ошибка при записи в Excel:\n{e}",
                        parent=self,
                    )

            self._loaded_context = self._capture_current_context()
            self._loaded_context["header_id"] = self._active_header_id
            self._mark_saved(auto=is_auto)

            if show_messages and not is_auto:
                fpath = self._current_file_path()
                if fpath:
                    messagebox.showinfo(
                        "Сохранение",
                        f"Табель сохранён в БД и в файл:\n{fpath}",
                        parent=self,
                    )
                else:
                    messagebox.showinfo(
                        "Сохранение",
                        "Табель сохранён в БД.",
                        parent=self,
                    )

            return True

        finally:
            self._saving = False

            # Если во время сохранения были новые изменения,
            # ставим одно дополнительное автосохранение.
            if self._save_queued and not self.read_only:
                self._save_queued = False

                if self._auto_save_job is None:
                    self._auto_save_job = self.after(
                        250,
                        self._auto_save_callback,
                    )

    def save_all(self):
        self._save_all_internal(show_messages=True, is_auto=False)

    # --------------------------------------------------------
    # Автоподгонка колонок
    # --------------------------------------------------------

    def _content_total_width(self, fio_px: Optional[int] = None) -> int:
        px = self.COLPX.copy()
        if fio_px is not None:
            px["fio"] = fio_px
    
        return (
            px["fio"]
            + px["tbn"]
            + 31 * px["day"]
            + px["days"]
            + px.get("hours", 58)
            + px.get("ot_day", px.get("hours", 58))
            + px.get("ot_night", px.get("hours", 58))
            + px["del"]
        )

    def _auto_fit_columns(self):
        try:
            viewport = self.grid.body.winfo_width() if hasattr(self, "grid") else 0
        except Exception:
            viewport = 0

        if viewport <= 1:
            self.after(120, self._auto_fit_columns)
            return

        total = self._content_total_width()
        new_fio = self.COLPX["fio"]
        if total < viewport:
            new_fio = min(self.MAX_FIO_PX, self.COLPX["fio"] + (viewport - total))

        if int(new_fio) != int(self.COLPX["fio"]):
            self.COLPX["fio"] = int(new_fio)
            try:
                if hasattr(self, "grid"):
                    self.grid.COLPX = self.COLPX
                    self.grid._build_columns()
                    self.grid._draw_header()
                    self._grid_refresh(rows_changed=True)
            except Exception:
                logger.exception("Ошибка автоподгонки колонок")

    def _on_window_configure(self, _evt):
        try:
            if self._fit_job is not None:
                self.after_cancel(self._fit_job)
        except Exception:
            pass
        self._fit_job = self.after(150, self._auto_fit_columns)

# ============================================================
# Мои табели
# ============================================================

class MyTimesheetsPage(tk.Frame):
    def __init__(self, master, app_ref):
        super().__init__(master, bg=TS_COLORS["bg"])

        self.app_ref = app_ref

        self.tree = None
        self._headers: List[Dict[str, Any]] = []

        self.var_year = tk.StringVar(
            value=str(datetime.now().year)
        )
        self.var_month = tk.StringVar(value="Все")
        self.var_dep = tk.StringVar()
        self.var_obj_addr = tk.StringVar()

        self._build_ui()
        self._load_data()

    def _build_ui(self):
        hdr = tk.Frame(self, bg=TS_COLORS["accent"], pady=4)
        hdr.pack(fill="x")
        tk.Label(
            hdr,
            text="📂 Мои табели",
            font=("Segoe UI", 12, "bold"),
            bg=TS_COLORS["accent"],
            fg="white",
            padx=12,
        ).pack(side="left")

        filter_pnl = tk.LabelFrame(
            self,
            text=" 🔍 Фильтры ",
            font=("Segoe UI", 9, "bold"),
            bg=TS_COLORS["panel"],
            fg=TS_COLORS["accent"],
            relief="groove",
            bd=1,
            padx=10,
            pady=8,
        )
        filter_pnl.pack(fill="x", padx=10, pady=(8, 4))

        tk.Label(filter_pnl, text="Год:", font=("Segoe UI", 9), bg=TS_COLORS["panel"]).grid(
            row=0, column=0, sticky="e", padx=(0, 6), pady=3
        )
        tk.Spinbox(
            filter_pnl,
            from_=2000,
            to=2100,
            width=7,
            textvariable=self.var_year,
            font=("Segoe UI", 9),
        ).grid(row=0, column=1, sticky="w", pady=3)

        tk.Label(filter_pnl, text="Месяц:", font=("Segoe UI", 9), bg=TS_COLORS["panel"]).grid(
            row=0, column=2, sticky="e", padx=(16, 6), pady=3
        )
        cmb_month = ttk.Combobox(
            filter_pnl,
            state="readonly",
            width=14,
            textvariable=self.var_month,
            values=["Все"] + [month_name_ru(i) for i in range(1, 13)],
        )
        cmb_month.grid(row=0, column=3, sticky="w", pady=3)

        tk.Label(filter_pnl, text="Подразделение:", font=("Segoe UI", 9), bg=TS_COLORS["panel"]).grid(
            row=1, column=0, sticky="e", padx=(0, 6), pady=3
        )
        ttk.Entry(filter_pnl, width=26, textvariable=self.var_dep, font=("Segoe UI", 9)).grid(
            row=1, column=1, sticky="w", pady=3
        )

        tk.Label(filter_pnl, text="Объект (адрес):", font=("Segoe UI", 9), bg=TS_COLORS["panel"]).grid(
            row=1, column=2, sticky="e", padx=(16, 6), pady=3
        )
        ttk.Entry(filter_pnl, width=36, textvariable=self.var_obj_addr, font=("Segoe UI", 9)).grid(
            row=1, column=3, sticky="w", pady=3
        )

        btn_frame = tk.Frame(filter_pnl, bg=TS_COLORS["panel"])
        btn_frame.grid(row=0, column=4, rowspan=2, sticky="e", padx=(20, 0))

        tk.Button(
            btn_frame,
            text="🔄 Применить",
            font=("Segoe UI", 9, "bold"),
            bg=TS_COLORS["btn_save_bg"],
            fg=TS_COLORS["btn_save_fg"],
            activebackground="#0d47a1",
            activeforeground="white",
            relief="flat",
            cursor="hand2",
            padx=10,
            pady=4,
            command=self._load_data,
        ).pack(fill="x", pady=(0, 4))

        ttk.Button(btn_frame, text="Сбросить фильтры", command=self._reset_filters).pack(fill="x", pady=(0, 4))
        ttk.Button(btn_frame, text="📊 Выгрузить в Excel", command=self._export_to_excel).pack(fill="x")

        filter_pnl.grid_columnconfigure(3, weight=1)

        tbl_frame = tk.LabelFrame(
            self,
            text=" 📋 Список табелей ",
            font=("Segoe UI", 9, "bold"),
            bg=TS_COLORS["panel"],
            fg=TS_COLORS["accent"],
            relief="groove",
            bd=1,
        )
        tbl_frame.pack(fill="both", expand=True, padx=10, pady=(4, 4))

        cols = ("type", "year", "month", "object", "department", "updated_at")
        self.tree = ttk.Treeview(tbl_frame, columns=cols, show="headings", selectmode="browse")

        heads = {
            "type": ("Тип", 130, "center"),
            "year": ("Год", 70, "center"),
            "month": ("Месяц", 110, "center"),
            "object": ("Объект", 360, "w"),
            "department": ("Подразделение", 210, "w"),
            "updated_at": ("Обновлён", 150, "center"),
        }
        for col, (text, width, anchor) in heads.items():
            self.tree.heading(col, text=text)
            self.tree.column(col, width=width, anchor=anchor, stretch=(col == "object"))

        vsb = ttk.Scrollbar(tbl_frame, orient="vertical", command=self.tree.yview)
        self.tree.configure(yscrollcommand=vsb.set)
        self.tree.pack(side="left", fill="both", expand=True)
        vsb.pack(side="right", fill="y")

        self.tree.bind("<Double-1>", self._on_open)
        self.tree.bind("<Return>", self._on_open)

        bottom = tk.Frame(self, bg=TS_COLORS["accent_light"], pady=5)
        bottom.pack(fill="x", padx=10, pady=(0, 8))

        self.lbl_count = tk.Label(
            bottom,
            text="Табелей: 0",
            font=("Segoe UI", 9, "bold"),
            fg=TS_COLORS["accent"],
            bg=TS_COLORS["accent_light"],
        )
        self.lbl_count.pack(side="left", padx=10)

        tk.Label(
            bottom,
            text="Двойной щелчок или Enter — открыть табель для редактирования",
            font=("Segoe UI", 9, "italic"),
            fg="#555",
            bg=TS_COLORS["accent_light"],
        ).pack(side="right", padx=10)

    def _reset_filters(self):
        self.var_year.set(str(datetime.now().year))
        self.var_month.set("Все")
        self.var_dep.set("")
        self.var_obj_addr.set("")
        self._load_data()

    def _load_data(self):
        self.tree.delete(*self.tree.get_children())
        self._headers.clear()

        user = getattr(self.app_ref, "current_user", None) or {}
        user_id = user.get("id")
        if not user_id:
            messagebox.showwarning("Мои табели", "Не определён текущий пользователь.", parent=self)
            return

        try:
            year = int(normalize_spaces(self.var_year.get() or ""))
        except Exception:
            year = None

        month = None
        month_name = normalize_spaces(self.var_month.get() or "")
        if month_name and month_name != "Все":
            try:
                month = [month_name_ru(i) for i in range(1, 13)].index(month_name) + 1
            except ValueError:
                month = None

        dep = normalize_spaces(self.var_dep.get() or "") or None
        addr_substr = normalize_spaces(self.var_obj_addr.get() or "") or None

        try:
            headers = load_user_all_timesheet_headers(user_id, year, month, dep, addr_substr)
        except Exception as e:
            messagebox.showerror("Мои табели", f"Ошибка загрузки из БД:\n{e}", parent=self)
            return

        self._headers = headers

        for h in headers:
            month_ru = month_name_ru(h["month"]) if 1 <= h["month"] <= 12 else str(h["month"])
            obj_display = h["object_addr"] or ""
            if h.get("object_id"):
                obj_display = f"[{h['object_id']}] {obj_display}"

            upd = h.get("updated_at")
            upd_str = upd.strftime("%d.%m.%Y %H:%M") if isinstance(upd, datetime) else ""

            source = h.get("source", "object")
            iid = f"{source}:{int(h['id'])}"
            type_label = h.get("source_label") or ("Командировочный" if source == "trip" else "Объектный")
            
            self.tree.insert(
                "",
                "end",
                iid=iid,
                values=(
                    type_label,
                    h["year"],
                    month_ru,
                    obj_display,
                    h.get("department") or "",
                    upd_str,
                ),
            )

        self.lbl_count.config(text=f"Табелей: {len(headers)}")

    def _export_to_excel(self):
        if not self._headers:
            messagebox.showinfo("Экспорт", "Нет данных для выгрузки.", parent=self)
            return

        path = filedialog.asksaveasfilename(
            parent=self,
            title="Сохранить мои табели в Excel",
            defaultextension=".xlsx",
            initialfile=f"Мои_табели_{datetime.now().strftime('%Y%m%d_%H%M')}.xlsx",
            filetypes=[("Excel", "*.xlsx"), ("Все", "*.*")],
        )
        if not path:
            return

        try:
            wb = Workbook()
            ws = wb.active
            ws.title = "Мои табели"

            header = (
                [
                    "Тип табеля",
                    "Год",
                    "Месяц",
                    "Адрес",
                    "ID объекта",
                    "Подразделение",
                    "ФИО",
                    "Табельный №",
                    "ФИО бригадира",
                    "График работы",
                ]
                + [str(i) for i in range(1, 32)]
                + ["Итого дней", "Итого часов", "В т.ч. ночных", "Переработка день", "Переработка ночь"]
            )
            ws.append(header)

            widths = [6, 10, 40, 14, 22, 28, 12, 28, 28] + [6] * 31 + [10, 12, 16, 16, 16]
            for i, w in enumerate(widths, 1):
                ws.column_dimensions[get_column_letter(i)].width = w

            total_rows = 0
            for h in self._headers:
                if h.get("source") == "trip":
                    rows_data = load_trip_timesheet_rows_with_schedule_by_header_id(int(h["id"]))
                    brig_map = {}
                else:
                    rows_data = load_timesheet_rows_with_schedule_by_header_id(int(h["id"]))
                    brig_map = load_brigadiers_map_for_header(int(h["id"]))

                for r in rows_data:
                    tbn = normalize_tbn(r.get("tbn"))
                    brig_fio = brig_map.get(tbn, "") if tbn else ""

                    ws.append(
                        [
                            h.get("source_label") or ("Командировочный" if h.get("source") == "trip" else "Объектный"),
                            h["year"],
                            h["month"],
                            h.get("object_addr", ""),
                            h.get("object_id", ""),
                            h.get("department", ""),
                            r.get("fio", ""),
                            r.get("tbn", ""),
                            brig_fio,
                            r.get("work_schedule", ""),
                        ]
                        + (r.get("hours_raw") or [None] * 31)
                        + [
                            r.get("total_days"),
                            r.get("total_hours"),
                            r.get("night_hours"),
                            r.get("overtime_day"),
                            r.get("overtime_night"),
                        ]
                    )
                    total_rows += 1

            wb.save(path)
            messagebox.showinfo("Экспорт", f"Готово.\nСтрок: {total_rows}\nФайл: {path}", parent=self)
        except Exception as e:
            logger.exception("Ошибка экспорта моих табелей")
            messagebox.showerror("Экспорт", f"Ошибка:\n{e}", parent=self)

    def _get_selected_header(self) -> Optional[Dict[str, Any]]:
        sel = self.tree.selection()
        if not sel:
            return None
    
        try:
            raw = str(sel[0])
            if ":" in raw:
                source, id_part = raw.split(":", 1)
                hid = int(id_part)
            else:
                source = "object"
                hid = int(raw)
    
            return next(
                (
                    h for h in self._headers
                    if int(h["id"]) == hid
                    and str(h.get("source", "object")) == source
                ),
                None,
            )
        except Exception:
            return None

    def _on_open(self, event=None):
        h = self._get_selected_header()
        if not h:
            return
    
        source = h.get("source", "object")
        hid = int(h["id"])
    
        if source == "trip":
            if TripTimesheetPage is None:
                messagebox.showerror(
                    "Командировочный табель",
                    "Модуль командировочных табелей недоступен.",
                    parent=self,
                )
                return
    
            key = f"trip_timesheet_{hid}"
    
            def builder(parent):
                page = TripTimesheetPage(parent, self.app_ref)
                page.after_idle(
                    lambda: page.open_by_context(
                        object_id=h.get("object_id"),
                        object_addr=h.get("object_addr") or "",
                        year=int(h.get("year") or datetime.now().year),
                        month=int(h.get("month") or datetime.now().month),
                    )
                )
                return page
    
            if hasattr(self.app_ref, "open_page_in_tab"):
                self.app_ref.open_page_in_tab(key, builder)
            else:
                self.app_ref._show_page(key, builder)
    
            _set_trip_timesheet_tab_title(self.app_ref, key, h)
            return
    
        key = f"timesheet_{hid}"
        builder = lambda parent: TimesheetPage(
            parent,
            app_ref=self.app_ref,
            init_header_id=hid,
            init_object_id=h.get("object_id"),
            init_object_addr=h.get("object_addr"),
            init_department=h.get("department"),
            init_year=h.get("year"),
            init_month=h.get("month"),
            read_only=False,
            owner_user_id=h.get("user_id") or (getattr(self.app_ref, "current_user", None) or {}).get("id"),
        )
    
        if hasattr(self.app_ref, "open_page_in_tab"):
            self.app_ref.open_page_in_tab(key, builder)
        else:
            self.app_ref._show_page(key, builder)
    
        _set_timesheet_tab_title(self.app_ref, key, h)

# ============================================================
# Реестр табелей
# ============================================================

class TimesheetRegistryPage(tk.Frame):
    def __init__(self, master, app_ref):
        super().__init__(master, bg=TS_COLORS["bg"])
        self.app_ref = app_ref

        self.tree = None
        self._headers: List[Dict[str, Any]] = []
        self._all_departments: List[str] = []
        self._all_users: List[Tuple[int, str]] = []

        self.var_year = tk.StringVar(value=str(datetime.now().year))
        self.var_month = tk.StringVar(value="Все")
        self.var_dep = tk.StringVar(value="Все")
        self.var_obj_addr = tk.StringVar()
        self.var_obj_id = tk.StringVar()
        self.var_user = tk.StringVar(value="Все")

        self._filter_job = None

        self._build_ui()
        self._load_departments()
        self._load_users()
        self._load_data()

    def _build_ui(self):
        hdr = tk.Frame(self, bg=TS_COLORS["accent"], pady=6)
        hdr.pack(fill="x")
        tk.Label(
            hdr,
            text="📊 Реестр табелей",
            font=("Segoe UI", 12, "bold"),
            bg=TS_COLORS["accent"],
            fg="white",
            padx=12,
        ).pack(side="left")

        filter_pnl = tk.LabelFrame(
            self,
            text=" 🔍 Фильтры ",
            font=("Segoe UI", 9, "bold"),
            bg=TS_COLORS["panel"],
            fg=TS_COLORS["accent"],
            relief="groove",
            bd=1,
            padx=10,
            pady=8,
        )
        filter_pnl.pack(fill="x", padx=10, pady=(8, 4))

        fields_frame = tk.Frame(filter_pnl, bg=TS_COLORS["panel"])
        fields_frame.pack(side="left", fill="x", expand=True)

        btn_frame = tk.Frame(filter_pnl, bg=TS_COLORS["panel"])
        btn_frame.pack(side="right", padx=(20, 0))

        row0 = tk.Frame(fields_frame, bg=TS_COLORS["panel"])
        row0.pack(fill="x", pady=(0, 4))

        tk.Label(row0, text="Год:", font=("Segoe UI", 9), bg=TS_COLORS["panel"]).pack(side="left", padx=(0, 4))
        tk.Spinbox(row0, from_=2000, to=2100, width=6, textvariable=self.var_year, font=("Segoe UI", 9)).pack(side="left")
        self.var_year.trace_add("write", self._on_year_changed)

        tk.Label(row0, text="Месяц:", font=("Segoe UI", 9), bg=TS_COLORS["panel"]).pack(side="left", padx=(16, 4))
        cmb_month = ttk.Combobox(
            row0,
            state="readonly",
            width=12,
            textvariable=self.var_month,
            values=["Все"] + [month_name_ru(i) for i in range(1, 13)],
        )
        cmb_month.pack(side="left")
        cmb_month.bind("<<ComboboxSelected>>", lambda _e: self._load_data())

        tk.Label(row0, text="Подразделение:", font=("Segoe UI", 9), bg=TS_COLORS["panel"]).pack(side="left", padx=(16, 4))
        self._cmb_dep = ttk.Combobox(row0, state="readonly", width=100, textvariable=self.var_dep, values=["Все"])
        self._cmb_dep.pack(side="left")
        self._cmb_dep.bind("<<ComboboxSelected>>", lambda _e: self._load_data())

        row1 = tk.Frame(fields_frame, bg=TS_COLORS["panel"])
        row1.pack(fill="x")

        tk.Label(row1, text="Объект (адрес):", font=("Segoe UI", 9), bg=TS_COLORS["panel"]).pack(side="left", padx=(0, 4))
        ttk.Entry(row1, width=32, textvariable=self.var_obj_addr, font=("Segoe UI", 9)).pack(side="left")
        self.var_obj_addr.trace_add("write", self._on_text_filter_changed)

        tk.Label(row1, text="ID объекта:", font=("Segoe UI", 9), bg=TS_COLORS["panel"]).pack(side="left", padx=(16, 4))
        ttk.Entry(row1, width=14, textvariable=self.var_obj_id, font=("Segoe UI", 9)).pack(side="left")
        self.var_obj_id.trace_add("write", self._on_text_filter_changed)

        tk.Label(row1, text="Пользователь:", font=("Segoe UI", 9), bg=TS_COLORS["panel"]).pack(side="left", padx=(16, 4))
        self._cmb_user = ttk.Combobox(
            row1,
            state="readonly",
            width=24,
            textvariable=self.var_user,
            values=["Все"],
        )
        self._cmb_user.pack(side="left")
        self._cmb_user.bind("<<ComboboxSelected>>", lambda _e: self._load_data())

        tk.Button(
            btn_frame,
            text="🔄 Применить",
            font=("Segoe UI", 9, "bold"),
            bg=TS_COLORS["btn_save_bg"],
            fg=TS_COLORS["btn_save_fg"],
            activebackground="#0d47a1",
            activeforeground="white",
            relief="flat",
            cursor="hand2",
            padx=10,
            pady=4,
            command=self._load_data,
        ).pack(fill="x", pady=(0, 4))

        ttk.Button(btn_frame, text="Сбросить фильтры", command=self._reset_filters).pack(fill="x", pady=(0, 4))
        ttk.Button(btn_frame, text="📊 Выгрузить в Excel", command=self._export_to_excel).pack(fill="x", pady=(0, 4))
        ttk.Button(btn_frame, text="📈 Отчёт по заполненности", command=self._export_fill_report).pack(fill="x")

        tbl_frame = tk.LabelFrame(
            self,
            text=" 📋 Список табелей ",
            font=("Segoe UI", 9, "bold"),
            bg=TS_COLORS["panel"],
            fg=TS_COLORS["accent"],
            relief="groove",
            bd=1,
        )
        tbl_frame.pack(fill="both", expand=True, padx=10, pady=(4, 4))

        cols = ("type", "year", "month", "object", "department", "user", "updated_at")
        self.tree = ttk.Treeview(tbl_frame, columns=cols, show="headings", selectmode="browse")

        heads = {
            "type": ("Тип", 130, "center"),
            "year": ("Год", 65, "center"),
            "month": ("Месяц", 95, "center"),
            "object": ("Объект", 290, "w"),
            "department": ("Подразделение", 180, "w"),
            "user": ("Пользователь", 180, "w"),
            "updated_at": ("Обновлён", 140, "center"),
        }
        for col, (text, width, anchor) in heads.items():
            self.tree.heading(col, text=text)
            self.tree.column(col, width=width, anchor=anchor, stretch=(col == "object"))

        vsb = ttk.Scrollbar(tbl_frame, orient="vertical", command=self.tree.yview)
        self.tree.configure(yscrollcommand=vsb.set)
        self.tree.pack(side="left", fill="both", expand=True)
        vsb.pack(side="right", fill="y")

        self.tree.bind("<Double-1>", self._on_open)
        self.tree.bind("<Return>", self._on_open)

        bottom = tk.Frame(self, bg=TS_COLORS["accent_light"], pady=5)
        bottom.pack(fill="x", padx=10, pady=(0, 8))

        self.lbl_count = tk.Label(
            bottom,
            text="Табелей: 0",
            font=("Segoe UI", 9, "bold"),
            fg=TS_COLORS["accent"],
            bg=TS_COLORS["accent_light"],
        )
        self.lbl_count.pack(side="left", padx=10)

        tk.Label(
            bottom,
            text="Двойной щелчок или Enter — открыть табель",
            font=("Segoe UI", 9, "italic"),
            fg="#555",
            bg=TS_COLORS["accent_light"],
        ).pack(side="right", padx=10)

    def _load_departments(self):
        self._all_departments = []
        try:
            with db_cursor() as (_conn, cur):
                cur.execute(
                    """
                    SELECT DISTINCT dep
                    FROM (
                        SELECT NULLIF(btrim(department), '') AS dep
                        FROM public.timesheet_headers
    
                        UNION
    
                        SELECT NULLIF(btrim(d.name), '') AS dep
                        FROM public.trip_timesheet_headers h
                        JOIN public.trip_timesheet_rows r ON r.header_id = h.id
                        LEFT JOIN public.employees e
                            ON btrim(COALESCE(e.tbn, '')) = btrim(COALESCE(r.tbn, ''))
                        LEFT JOIN public.departments d
                            ON d.id = e.department_id
                    ) x
                    WHERE dep IS NOT NULL
                    ORDER BY dep
                    """
                )
                self._all_departments = [normalize_spaces(r[0]) for r in cur.fetchall() if normalize_spaces(r[0])]
        except Exception:
            logger.exception("Ошибка загрузки списка подразделений реестра")
    
        values = ["Все"] + self._all_departments
        self._cmb_dep.configure(values=values)
        if not self.var_dep.get() or self.var_dep.get() == "Все":
            self.var_dep.set("Все")

    def _load_users(self):
        self._all_users = _load_timesheet_users_for_registry()
        values = ["Все"] + [name for _uid, name in self._all_users]
        try:
            self._cmb_user.configure(values=values)
        except Exception:
            pass

        current = normalize_spaces(self.var_user.get() or "Все")
        if current not in values:
            self.var_user.set("Все")

    def _on_text_filter_changed(self, *_):
        if self._filter_job is not None:
            self.after_cancel(self._filter_job)
        self._filter_job = self.after(400, self._load_data)

    def _on_year_changed(self, *_):
        if self._filter_job is not None:
            self.after_cancel(self._filter_job)
        self._filter_job = self.after(600, self._load_data)

    def _reset_filters(self):
        if self._filter_job is not None:
            self.after_cancel(self._filter_job)
            self._filter_job = None

        self.var_year.set(str(datetime.now().year))
        self.var_month.set("Все")
        self.var_dep.set("Все")
        self.var_obj_addr.set("")
        self.var_obj_id.set("")
        self.var_user.set("Все")
        self._load_data()

    def _load_data(self):
        if self._filter_job is not None:
            self.after_cancel(self._filter_job)
        self._filter_job = None

        self.tree.delete(*self.tree.get_children())
        self._headers.clear()

        year = None
        try:
            y = int(normalize_spaces(self.var_year.get() or ""))
            if 2000 <= y <= 2100:
                year = y
        except Exception:
            pass

        month = None
        month_name = normalize_spaces(self.var_month.get() or "")
        if month_name and month_name != "Все":
            for i in range(1, 13):
                if month_name_ru(i) == month_name:
                    month = i
                    break

        dep = normalize_spaces(self.var_dep.get() or "")
        if not dep or dep == "Все":
            dep = None

        addr_sub = normalize_spaces(self.var_obj_addr.get() or "") or None
        oid_sub = normalize_spaces(self.var_obj_id.get() or "") or None

        selected_user_name = normalize_spaces(self.var_user.get() or "")
        selected_user_id = None
        if selected_user_name and selected_user_name != "Все":
            for uid, display_name in self._all_users:
                if normalize_spaces(display_name) == selected_user_name:
                    selected_user_id = int(uid)
                    break

        try:
            headers = load_all_combined_timesheet_headers(
                year=year,
                month=month,
                department=dep,
                object_addr_substr=addr_sub,
                object_id_substr=oid_sub,
                user_id=selected_user_id,
            )
        except Exception as e:
            messagebox.showerror("Реестр табелей", f"Ошибка загрузки из БД:\n{e}", parent=self)
            return

        self._headers = headers

        for h in headers:
            yr = h["year"]
            mn = h["month"]
            addr = h.get("object_addr") or ""
            oid = h.get("object_id") or ""
            dep_val = h.get("department") or ""
            user_name = h.get("full_name") or h.get("username") or ""
            upd = h.get("updated_at")

            month_ru = month_name_ru(mn) if 1 <= mn <= 12 else str(mn)
            obj_display = f"[{oid}] {addr}" if oid else addr
            upd_str = upd.strftime("%d.%m.%Y %H:%M") if isinstance(upd, datetime) else str(upd or "")

            source = h.get("source", "object")
            iid = f"{source}:{int(h['id'])}"
            type_label = h.get("source_label") or ("Командировочный" if source == "trip" else "Объектный")
            
            self.tree.insert(
                "",
                "end",
                iid=iid,
                values=(
                    type_label,
                    yr,
                    month_ru,
                    obj_display,
                    dep_val,
                    user_name,
                    upd_str,
                ),
            )

        self.lbl_count.config(text=f"Табелей: {len(headers)}")

    def _load_internal_codes_map(self) -> Dict[str, str]:
        """
        Возвращает словарь {object_id(str): internal_code(str)}
        для объектов из текущего списка заголовков.
        """
        codes: Dict[str, str] = {}

        obj_ids = {
            normalize_spaces(str(h.get("object_id") or ""))
            for h in self._headers
        }
        obj_ids.discard("")

        if not obj_ids:
            return codes

        try:
            with db_cursor() as (_conn, cur):
                cur.execute(
                    """
                    SELECT excel_id, internal_code
                      FROM public.objects
                     WHERE excel_id = ANY(%s)
                    """,
                    (list(obj_ids),),
                )
                for excel_id, internal_code in cur.fetchall():
                    key = normalize_spaces(str(excel_id or ""))
                    if key:
                        codes[key] = normalize_spaces(str(internal_code or ""))
        except Exception:
            logger.exception("Ошибка загрузки внутренних шифров объектов для реестра табелей")

        return codes

    def _load_positions_map(self) -> Dict[str, str]:
        """
        Возвращает словарь {tbn: position} для всех сотрудников.
        """
        positions: Dict[str, str] = {}
        
        try:
            with db_cursor() as (_conn, cur):
                cur.execute(
                    """
                    SELECT NULLIF(btrim(tbn), ''), NULLIF(btrim(position), '')
                    FROM public.employees
                    WHERE tbn IS NOT NULL AND tbn != ''
                    """
                )
                for tbn, position in cur.fetchall():
                    if tbn:
                        positions[normalize_spaces(tbn)] = normalize_spaces(position or "")
        except Exception:
            logger.exception("Ошибка загрузки должностей сотрудников")
        
        return positions
    
    def _export_to_excel(self):
        if not self._headers:
            messagebox.showinfo("Экспорт", "Нет данных для выгрузки.", parent=self)
            return
    
        path = filedialog.asksaveasfilename(
            parent=self,
            title="Сохранить реестр табелей в Excel",
            defaultextension=".xlsx",
            initialfile=f"Реестр_табелей_{datetime.now().strftime('%Y%m%d_%H%M%S')}.xlsx",
            filetypes=[("Excel", "*.xlsx"), ("Все", "*.*")],
        )
        if not path:
            return
    
        codes_map = self._load_internal_codes_map()
        positions_map = self._load_positions_map()
    
        try:
            wb = Workbook()
            ws = wb.active
            ws.title = "Реестр табелей"
    
            header_row = (
                [
                    "Тип табеля",
                    "Год",
                    "Месяц",
                    "Адрес",
                    "ID объекта",
                    "Внутренний шифр",
                    "Подразделение",
                    "Пользователь",
                    "ФИО",
                    "Табельный №",
                    "Должность",
                    "График работы",
                ]
                + [str(i) for i in range(1, 32)]
                + ["Итого_дней", "Итого_часов", "Дни_МО_К", "В т.ч. ночных", "Переработка_день", "Переработка_ночь"]
            )
            ws.append(header_row)
    
            widths = [6, 10, 40, 14, 18, 22, 22, 28, 12, 25, 28] + [6] * 31 + [10, 14, 10, 16, 16, 16]
            for i, w in enumerate(widths, 1):
                ws.column_dimensions[get_column_letter(i)].width = w
    
            def count_mo_k_days(hours_raw):
                """Подсчитывает количество дней с отметками МО или К"""
                if not hours_raw:
                    return 0
                count = 0
                for val in hours_raw:
                    if val is not None:
                        val_str = str(val).strip().upper()
                        if val_str in ("МО", "К"):
                            count += 1
                return count
    
            total_rows = 0
            for h in self._headers:
                if h.get("source") == "trip":
                    rows = load_trip_timesheet_rows_with_schedule_by_header_id(int(h["id"]))
                else:
                    rows = load_timesheet_rows_with_schedule_by_header_id(int(h["id"]))
    
                user_display = h.get("full_name") or h.get("username") or ""
                obj_id_val = normalize_spaces(str(h.get("object_id") or ""))
                internal_code = codes_map.get(obj_id_val, "")
    
                for r in rows:
                    mo_k_count = count_mo_k_days(r.get("hours_raw"))
                    
                    tbn = normalize_spaces(str(r.get("tbn") or ""))
                    position = positions_map.get(tbn, "")
                    
                    ws.append(
                        [
                            h.get("source_label") or ("Командировочный" if h.get("source") == "trip" else "Объектный"),
                            h["year"],
                            h["month"],
                            h.get("object_addr", ""),
                            h.get("object_id", ""),
                            internal_code,
                            h.get("department", ""),
                            user_display,
                            r["fio"],
                            r["tbn"],
                            position,
                            r.get("work_schedule", ""),
                        ]
                        + (r.get("hours_raw") or [None] * 31)
                        + [
                            r.get("total_days"),
                            r.get("total_hours"),
                            mo_k_count,
                            r.get("night_hours"),
                            r.get("overtime_day"),
                            r.get("overtime_night"),
                        ]
                    )
                    total_rows += 1
    
            wb.save(path)
            messagebox.showinfo("Экспорт", f"Готово.\nСтрок: {total_rows}\nФайл: {path}", parent=self)
        except Exception as e:
            logger.exception("Ошибка экспорта реестра табелей")
            messagebox.showerror("Экспорт", f"Ошибка:\n{e}", parent=self)

    def _export_fill_report(self):
        if not self._headers:
            messagebox.showinfo("Отчёт по заполненности", "Нет данных для выгрузки.", parent=self)
            return

        import calendar as _cal

        today = datetime.now().date()
        path = filedialog.asksaveasfilename(
            parent=self,
            title="Сохранить отчёт по заполненности",
            defaultextension=".xlsx",
            initialfile=f"Заполненность_табелей_{today.strftime('%Y%m%d')}.xlsx",
            filetypes=[("Excel", "*.xlsx"), ("Все", "*.*")],
        )
        if not path:
            return

        try:
            wb = Workbook()
            ws = wb.active
            ws.title = "Заполненность"

            ws.append(
                [
                    "Объект (адрес)",
                    "ID объекта",
                    "Подразделение",
                    "Пользователь",
                    "Год",
                    "Месяц",
                    "Дата обновления",
                    "Дней в периоде",
                    "Дней заполнено",
                    "Заполненность, %",
                ]
            )

            col_widths = [45, 14, 24, 24, 8, 12, 20, 16, 16, 18]
            for i, w in enumerate(col_widths, 1):
                ws.column_dimensions[get_column_letter(i)].width = w

            for cell in ws[1]:
                cell.font = Font(bold=True)

            red_fill = PatternFill("solid", fgColor="FFC7CE")
            yellow_fill = PatternFill("solid", fgColor="FFEB9C")
            green_fill = PatternFill("solid", fgColor="C6EFCE")

            row_num = 2
            for h in self._headers:
                yr = int(h["year"])
                mn = int(h["month"])
                addr = h.get("object_addr") or ""
                obj_id = h.get("object_id") or ""
                dep = h.get("department") or ""
                user_disp = h.get("full_name") or h.get("username") or ""
                upd = h.get("updated_at")
                upd_str = upd.strftime("%d.%m.%Y %H:%M") if isinstance(upd, datetime) else ""
                month_ru = month_name_ru(mn) if 1 <= mn <= 12 else str(mn)

                last_day = _cal.monthrange(yr, mn)[1]
                period_end = min(today, date(yr, mn, last_day))
                period_start = date(yr, mn, 1)

                if period_end < period_start:
                    days_in_period = 0
                    days_filled = 0
                else:
                    days_in_period = (period_end - period_start).days + 1
                    if h.get("source") == "trip":
                        rows = load_trip_timesheet_rows_by_header_id(int(h["id"]))
                    else:
                        rows = load_timesheet_rows_by_header_id(int(h["id"]))
                    days_filled = 0
                    for d_idx in range(days_in_period):
                        for row in rows:
                            hrs = row.get("hours_raw") or []
                            if d_idx < len(hrs) and hrs[d_idx] is not None and str(hrs[d_idx]).strip():
                                days_filled += 1
                                break

                pct = round(days_filled / days_in_period * 100, 1) if days_in_period > 0 else 0.0

                ws.append(
                    [
                        addr,
                        obj_id,
                        dep,
                        user_disp,
                        yr,
                        month_ru,
                        upd_str,
                        days_in_period,
                        days_filled,
                        pct,
                    ]
                )

                cell = ws.cell(row=row_num, column=10)
                try:
                    v = float(cell.value or 0)
                    cell.fill = red_fill if v < 50 else yellow_fill if v < 90 else green_fill
                except Exception:
                    pass

                row_num += 1

            wb.save(path)
            messagebox.showinfo(
                "Отчёт по заполненности",
                f"Готово.\nТабелей: {len(self._headers)}\nФайл: {path}",
                parent=self,
            )
        except Exception as e:
            logger.exception("Ошибка выгрузки отчёта по заполненности")
            messagebox.showerror("Отчёт по заполненности", f"Ошибка:\n{e}", parent=self)

    def _get_selected_header(self) -> Optional[Dict[str, Any]]:
        sel = self.tree.selection()
        if not sel:
            return None
    
        try:
            raw = str(sel[0])
            if ":" in raw:
                source, id_part = raw.split(":", 1)
                hid = int(id_part)
            else:
                source = "object"
                hid = int(raw)
    
            return next(
                (
                    h for h in self._headers
                    if int(h["id"]) == hid
                    and str(h.get("source", "object")) == source
                ),
                None,
            )
        except Exception:
            return None

    def _on_open(self, event=None):
        h = self._get_selected_header()
        if not h:
            return
    
        role = (
            getattr(self.app_ref, "current_user", None) or {}
        ).get("role") or "specialist"
        
        is_admin = str(role).strip().lower() in {
            "admin",
            "administrator",
            "администратор",
        }
        
        read_only = not is_admin
    
        source = h.get("source", "object")
        hid = int(h["id"])
    
        if source == "trip":
            if TripTimesheetPage is None:
                messagebox.showerror(
                    "Командировочный табель",
                    "Модуль командировочных табелей недоступен.",
                    parent=self,
                )
                return
    
            key = f"trip_timesheet_{hid}"
    
            def builder(parent):
                page = TripTimesheetPage(parent, self.app_ref)
                page.after_idle(
                    lambda: page.open_by_context(
                        object_id=h.get("object_id"),
                        object_addr=h.get("object_addr") or "",
                        year=int(h.get("year") or datetime.now().year),
                        month=int(h.get("month") or datetime.now().month),
                    )
                )
    
                # ВАЖНО:
                # Сейчас TripTimesheetPage не поддерживает read_only.
                # Поэтому это только визуальное открытие.
                # Если нужен запрет редактирования для не-админов,
                # нужно доработать TripTimesheetPage отдельно.
                return page
    
            if hasattr(self.app_ref, "open_page_in_tab"):
                self.app_ref.open_page_in_tab(key, builder)
            else:
                self.app_ref._show_page(key, builder)
    
            _set_trip_timesheet_tab_title(self.app_ref, key, h)
            return
    
        key = f"timesheet_{hid}"
        builder = lambda parent: TimesheetPage(
            parent,
            app_ref=self.app_ref,
            init_header_id=hid,
            init_object_id=h.get("object_id"),
            init_object_addr=h.get("object_addr"),
            init_department=h.get("department"),
            init_year=int(h.get("year") or 0),
            init_month=int(h.get("month") or 0),
            read_only=read_only,
            owner_user_id=h.get("user_id"),
        )
    
        if hasattr(self.app_ref, "open_page_in_tab"):
            self.app_ref.open_page_in_tab(key, builder)
        else:
            self.app_ref._show_page(key, builder)
    
        _set_timesheet_tab_title(self.app_ref, key, h)
# ============================================================
# API для main_app
# ============================================================


def create_timesheet_page(parent, app_ref, **kwargs) -> TimesheetPage:
    return TimesheetPage(parent, app_ref=app_ref, **kwargs)


def create_my_timesheets_page(parent, app_ref) -> MyTimesheetsPage:
    return MyTimesheetsPage(parent, app_ref=app_ref)


def create_timesheet_registry_page(parent, app_ref) -> TimesheetRegistryPage:
    return TimesheetRegistryPage(parent, app_ref=app_ref)


__all__ = [
    "set_db_pool",
    "TimesheetPage",
    "MyTimesheetsPage",
    "TimesheetRegistryPage",
    "create_timesheet_page",
    "create_my_timesheets_page",
    "create_timesheet_registry_page",
]

from __future__ import annotations
from typing import TYPE_CHECKING, NamedTuple

import pandas as pd
from pandas import ExcelWriter
from xlsxwriter.utility import xl_range, xl_rowcol_to_cell

if TYPE_CHECKING:
    from xlsxwriter import Workbook
    from xlsxwriter.format import Format
    from xlsxwriter.worksheet import Worksheet


class WorkbookFormats(NamedTuple):
    header: Format
    row: Format
    row_alt: Format
    grp_break: Format


class ExcelColors:
    blue = "#00BCEB"
    green = "#6ABF4B"
    yellow = "#EED202"
    red = "#E2231A"
    row = "#B8CCE4"
    row_alt = "#DCE6F1"
    header = "#4F81BD"
    gray = "#BFBFBF"


def add_workbook_formats(workbook: "Workbook") -> WorkbookFormats:
    """Mutates the workbook and returns the created formats"""
    fmt_header = workbook.add_format(
        {
            "bold": True,
            "bg_color": ExcelColors.header,
            "font_color": "white",
            "right": 1,
            "right_color": "white",
            "bottom": 3,
            "bottom_color": "white",
            "left": 1,
            "left_color": "white",
        }
    )
    fmt_row = workbook.add_format(
        {"bg_color": ExcelColors.row, "border": 1, "border_color": "white"}
    )
    fmt_row_alt = workbook.add_format(
        {"bg_color": ExcelColors.row_alt, "border": 1, "border_color": "white"}
    )
    # Draws a thick black line at the bottom of the group
    fmt_grp_break = workbook.add_format({"bottom_color": "black", "bottom": 3})

    return WorkbookFormats(fmt_header, fmt_row, fmt_row_alt, fmt_grp_break)


def format_multi_sheet(
    ws: "Worksheet", df_multi: pd.DataFrame, wb_formats: WorkbookFormats
):
    df_cols = df_multi.columns.tolist()
    col_serial = df_cols.index("serial_number")
    col_score = df_cols.index("score_rank")

    # We add two columns, a "resolved" column, and a hidden "group" column
    df_cols.append("resolved")
    df_cols.append("group")
    col_group = len(df_cols) - 1

    ws.write(1, col_group, 1)  # Starts the group counter at 1
    # Write the formula to increment the group counter by 1 every time the serial_number changes
    for row in range(2, len(df_multi) + 1):
        row_serial, row_prev_serial = (
            xl_rowcol_to_cell(row, col_serial),
            xl_rowcol_to_cell(row - 1, col_serial),
        )
        row_prev_group = xl_rowcol_to_cell(row - 1, col_group)
        ws.write_formula(
            row,
            col_group,
            f"=IF({row_serial}={row_prev_serial}, {row_prev_group}, {row_prev_group}+1)",
        )

    ws.conditional_format(
        xl_range(1, col_score, len(df_multi), col_score),
        {
            "type": "3_color_scale",
            "min_color": ExcelColors.red,
            "mid_color": ExcelColors.yellow,
            "max_color": ExcelColors.green,
            "min_type": "num",
            "mid_type": "num",
            "max_type": "num",
            "min_value": 0.0,
            "mid_value": 0.5,
            "max_value": 1.0,
        },
    )
    # Conditional formatting based on the score, which has to go before the row coloring, to work

    # Conditional formatting to alternate row colors based on the group counter
    range_group = xl_range(1, 0, len(df_multi), len(df_cols) - 1)
    fmt_form_row = f"ISODD({xl_rowcol_to_cell(1, col_group, col_abs=True)})"
    fmt_form_row_alt = f"ISEVEN({xl_rowcol_to_cell(1, col_group, col_abs=True)})"
    fmt_form_row_brk = (
        f"{xl_rowcol_to_cell(0, col_group, col_abs=True)}"
        f"={xl_rowcol_to_cell(1, col_group, col_abs=True)}"
    )
    ws.conditional_format(
        range_group,
        {"type": "formula", "criteria": fmt_form_row, "format": wb_formats.row},
    )
    ws.conditional_format(
        range_group,
        {"type": "formula", "criteria": fmt_form_row_alt, "format": wb_formats.row_alt},
    )
    ws.conditional_format(
        range_group,
        {
            "type": "formula",
            "criteria": fmt_form_row_brk,
            "format": wb_formats.grp_break,
        },
    )

    ws.add_table(
        0,
        0,
        last_row=max(len(df_multi), 1),
        last_col=len(df_cols) - 1,
        options={
            "header_row": True,
            "name": "Multi",
            "autofilter": False,
            "columns": [
                {"header": col, "header_format": wb_formats.header} for col in df_cols
            ],
        },
    )
    # Hide the group counter column
    ws.set_column(col_group, col_group, None, None, {"hidden": True})


def format_sheet_as_table(
    ws: "Worksheet", ws_name: str, n_rows: int, columns: list[str]
):
    n_cols = len(columns)
    ws.add_table(
        0,
        0,
        last_row=max(n_rows, 1),
        last_col=max(n_cols - 1, 1),
        options={
            "header_row": True,
            "name": ws_name,
            "autofilter": False,
            "columns": [{"header": col} for col in columns],
        },
    )


def format_workbook(
    writer: "ExcelWriter",
    df_multi: pd.DataFrame,
    df_single: pd.DataFrame,
    df_multi_same_parent: pd.DataFrame,
):
    """
    Apply formatting to the workbook.

    Requires that pd.ExcelWriter with engine="xlsxwriter" was used to create the workbook.
    df_multi and df_single should already be written to workbook.


    Parameters
    ----------
    writer : pd.ExcelWriter
    df_single: pd.DataFrame
        The dataframe that was written to the workbook
    df_multi: pd.DataFrame
        The dataframe that was written to the workbook
    df_multi_same_parent: pd.DataFrame


    Notes
    -----
    The following formatting is applied:
        - Mimic look of table (All Sheets)
        - Within Serial Number groups, alternate row colors (Multi,Single)
        - Color scale score (Multi)
    """
    workbook = writer.book
    wb_formats = add_workbook_formats(workbook)
    sheet_multi = writer.sheets["Multi"]

    format_multi_sheet(ws=sheet_multi, df_multi=df_multi, wb_formats=wb_formats)

    # Single Sheet - Just a Simple Table
    sheet_single = writer.sheets["Single"]
    format_sheet_as_table(
        ws=sheet_single,
        ws_name="Single",
        n_rows=len(df_single),
        columns=df_single.columns.tolist(),
    )

    # Sheet Multi_shared parent
    sheet_multi_same_parent = writer.sheets["Multi_with_same_Parent"]
    format_sheet_as_table(
        ws=sheet_multi_same_parent,
        ws_name="Multi_with_same_Parent",
        n_rows=len(df_multi_same_parent),
        columns=df_multi_same_parent.columns.tolist(),
    )

    # For all sheets, try to autofit the columns
    for sheet in writer.sheets.values():
        if hasattr(sheet, "autofit"):
            sheet.autofit()

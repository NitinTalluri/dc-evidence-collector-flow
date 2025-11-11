from typing import Optional
from datetime import date, datetime
from zoneinfo import ZoneInfo
from itertools import zip_longest
import pandas as pd

from dc_evidence_collector_flow.common.models import RowData
from dc_evidence_collector_flow.common.settings import Settings

UTC = ZoneInfo("UTC")


def parse_date(value):
    match value:
        case str():
            return date.fromisoformat(value)
        case date():
            return value
        case None:
            return datetime.now().replace(tzinfo=UTC).date()
        case _:
            raise TypeError(f"Unsupported type for date parsing: {type(value)}")


def build_row_data(row: dict) -> Optional[RowData]:
    """
    Processes a single row:
    - Validates and cleans the serial number.
    - Returns RowData if valid, else None.
    """
    serial_number = row.get("serial_number")

    if not isinstance(serial_number, str):
        return None

    serial_number = serial_number.strip()
    if not (1 < len(serial_number) < 24):
        return None

    return RowData(**{**row, "serial_number": serial_number})


def insert_data_generator(
    rows_inner: list[RowData], request_id: int, mapping: dict[str, int]
):
    batched_rows: list[list[RowData]] = [
        list(filter(None, batch))
        for batch in zip_longest(*[iter(rows_inner)] * 5000)
    ]
    for batch in batched_rows:
        row_inserts = [
            {
                "request_id": request_id,
                "instance_id": mapping.get(row.serial_number),
                "host_name": row.host_name,
                "ip_address": row.ip_address,
                "serial_number": row.serial_number,
                "product_id": row.product_id,
                "product_family": row.product_family,
                "product_subtype": row.product_subtype,
                "product_type": row.product_type,
                "equipment_type": row.equipment_type,
                "snmp_sys_location": row.snmp_sys_location,
                "sw_type": row.sw_type,
                "sw_version": row.sw_version,
                "inventory": row.inventory,
                "segment": row.segment,
                "collection_date": row.collection_date,
                "inventory_source": row.inventory_source,
                "relationship": row.relationship,
                "notes_1": row.notes_1,
                "notes_2": row.notes_2,
            }
            for row in batch
        ]
        yield row_inserts


def get_instances_from_df(df: pd.DataFrame) -> set[int]:
    return set(
        pd.to_numeric(df["instance_id"], errors="coerce")
        .dropna()
        .astype("Int64")
        .dropna()
        .astype(int)
        .tolist()
    )


def payload_generator(data: set[int], settings: Settings):
    # noinspection PyArgumentList
    batched_ids = [
        list(filter(None, batch)) for batch in zip_longest(*[iter(data)] * 10000)
    ]

    for batch in batched_ids:
        yield {
            "userId": settings.requested_by,
            "ddl_action": "set",
            "engagementId": settings.dc_engagement_id,
            "comment": f"Applying 'Resolved' tag to Serial Numbers from Collector Upload Request Id #{settings.request_id}",
            "tagId": 1411,
            "instance": batch,
        }

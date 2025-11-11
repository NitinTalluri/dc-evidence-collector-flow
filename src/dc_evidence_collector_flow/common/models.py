from pydantic import BaseModel
from dataclasses import dataclass, field
from typing import Optional
from datetime import date
import pandas as pd
from dc_evidence_collector_flow.common.actions import parse_date, build_row_data


class InputParameters(BaseModel):
    dc_engagement_id: int
    notification_id: int
    request_id: int
    request_json_loc: str
    requested_by: str


@dataclass(slots=True)
class RowData:
    host_name: Optional[str] = None
    notes_1: Optional[str] = None
    notes_2: Optional[str] = None
    ip_address: Optional[str] = None
    serial_number: Optional[str] = None
    product_id: Optional[str] = None
    product_family: Optional[str] = None
    product_subtype: Optional[str] = None
    product_type: Optional[str] = None
    equipment_type: Optional[str] = None
    snmp_sys_location: Optional[str] = None
    sw_type: Optional[str] = None
    sw_version: Optional[str] = None
    inventory: Optional[str] = None
    segment: Optional[str] = None
    collection_date: date = field(default_factory=date.today)
    inventory_source: Optional[str] = None
    relationship: Optional[str] = None
    snmp_sys_name: Optional[str] = None
    child_hardware: Optional[str] = None
    collected_sn: Optional[str] = None
    parent_sn: Optional[str] = None
    product_name: Optional[str] = None
    item_type: Optional[str] = None
    customer: Optional[str] = None
    collected_and_non_collected_devices: Optional[str] = None
    sn_recognized: Optional[str] = None
    device_diagnostics_supported: Optional[str] = None

    def __post_init__(self):
        self.collection_date = parse_date(self.collection_date)


@dataclass(slots=True)
class FileMetadata:
    file_name_id: int
    effective_date: date
    source: str
    note: str
    dc_engagement_id: int
    rows: list[RowData]

    def __post_init__(self):
        self.effective_date = parse_date(self.effective_date)

    @classmethod
    def from_payload(cls, payload: dict) -> "FileMetadata":

        rows = [
            row_data for r in payload.get("rows", [])
            if (row_data := build_row_data(r)) is not None
        ]
        return cls(
            file_name_id=payload["file_name_id"],
            effective_date=payload["effective_date"],
            source=payload["source"],
            note=payload["note"],
            dc_engagement_id=payload["dc_engagement_id"],
            rows=rows,
        )


@dataclass(slots=True)
class FileLoader(FileMetadata):
    request_id: int
    requested_by: str

    @classmethod
    def from_metadata(
        cls, metadata: FileMetadata, request_id: int, requested_by: str
    ) -> "FileLoader":
        return cls(
            file_name_id=metadata.file_name_id,
            effective_date=metadata.effective_date,
            source=metadata.source,
            note=metadata.note,
            dc_engagement_id=metadata.dc_engagement_id,
            rows=metadata.rows,
            request_id=request_id,
            requested_by=requested_by,
        )


@dataclass(slots=True)
class ResolvedSerials:
    instance_id: int
    serial_number: str

    def __post_init__(self):
        # Ensure instance_id is an integer, even if it comes in as a float string like '123.0'
        self.instance_id = int(self.instance_id)


@dataclass()
class SerialResolutionResult:
    sn_mapping: dict[str, int]
    unscoped_serials: set[str]
    unknown_serials: set[str]
    prior_resolved_serials: list[ResolvedSerials]
    df_result: pd.DataFrame

    single_serials: set[str] = field(init=False)
    multi_serials: set[str] = field(init=False)
    multi_same_parent_serials: set[str] = field(init=False)

    def __post_init__(self):
        is_prior = self.df_result["serial_number"].isin(
            {row.serial_number for row in self.prior_resolved_serials}
        )
        self.df_result = self.df_result.loc[~is_prior]
        self.single_serials = set(self.get_singles()["serial_number"])
        self.multi_serials = set(self.get_multis()["serial_number"])
        self.multi_same_parent_serials = set(
            self.get_multis_same_parent()["serial_number"]
        )

    def get_singles(self) -> pd.DataFrame:
        return self.df_result.loc[self.df_result["is_multi"] == "N"]

    def get_multis(self) -> pd.DataFrame:
        return self.df_result.loc[
            (self.df_result["is_multi"] == "Y")
            & (self.df_result["_multi_group_label"] != "multi_same_parent")
        ]

    def get_multis_same_parent(self) -> pd.DataFrame:
        return self.df_result.loc[
            (self.df_result["is_multi"] == "Y")
            & (self.df_result["_multi_group_label"] == "multi_same_parent")
        ]

    def get_statistics(self):
        return {
            "single": len(self.single_serials),
            "multi": len(self.multi_serials),
            "multi_same_parent": len(self.multi_same_parent_serials),
            "unscoped": len(self.unscoped_serials),
            "unknown": len(self.unknown_serials),
        }


class StoredProcException(Exception):
    """Raised when a stored procedure returns an error."""

    def __init__(self, message: str, error_code: Optional[int] = None):
        self.message = message
        self.error_code = error_code
        super().__init__(self.__str__())

    def __str__(self):
        return f"Error: {self.error_code} : {self.message}" if self.error_code else self.message
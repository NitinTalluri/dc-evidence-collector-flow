import os
from typing import TYPE_CHECKING, Optional, TypedDict

from common_prefect_next.blocks.database import TWarehouse, Warehouse
from common_prefect_next.blocks.environment import Env, TEnv
from common_prefect_next.utils import S3UriComponents

if TYPE_CHECKING:
    from sqlalchemy import Engine, table, String, Integer, column, DateTime


class Settings:
    env: TEnv
    warehouse: TWarehouse
    request_id: int
    requested_by: str
    dc_engagement_id: int
    debug: bool
    output_bucket: str

    def __init__(
        self,
        env: TEnv | Env,
        warehouse: TWarehouse | Warehouse,
        request_id: int,
        requested_by: str,
        engagement_id: int,
    ) -> None:
        self.env = Env(env).value
        self.warehouse = Warehouse(warehouse).value
        self.request_id = request_id
        self.requested_by = requested_by
        self.dc_engagement_id = engagement_id
        self.db_url = self.get_db_url_()
        self.db_schema = self.get_db_schema_()
        self.debug = os.getenv("DEBUG", "false").lower() == "true"
        self.output_bucket = os.getenv("OUTPUT_BUCKET", "dc-serial-resolution")

    def get_db_schema_(self) -> str:
        from common_prefect_next.tasks.db import get_db_schema

        return get_db_schema(self.env, schema=None)

    def get_db_url_(self) -> str:
        from common_prefect_next.tasks.db import get_db_url

        return get_db_url(env=self.env, warehouse=self.warehouse)

    def get_engine(
        self, db_url: Optional[str] = None, **session_kwargs: dict
    ) -> "Engine":
        from common_prefect_next.tasks.db import get_engine

        return get_engine(
            db_url if db_url is not None else self.db_url, **session_kwargs
        )

    @property
    def get_table_names(self):
        tables = {
            "serial_table": f"sn_serial_{self.request_id}_tmp",
            "loader_table": f"sn_loader_{self.request_id}_tmp",
            "prepped_table": f"sn_prepped_{self.request_id}_tmp",
            "resolved_table": f"sn_resolved_{self.request_id}_tmp",
            "engagement_tag_table": f"dc_engagement_tags_{self.dc_engagement_id}",
        }

        return tables

    def get_s3_uri(self) -> S3UriComponents:
        return S3UriComponents(
            bucket=self.output_bucket,
            key=f"{self.env}/excel/{self.request_id}.xlsx",
            file_name=f"{self.request_id}.xlsx",
        )


detail_table = table(
        "dc_evidence_collector_details",
        column("request_id", Integer),
        column("instance_id", Integer),
        column("host_name", String(500)),
        column("ip_address", String(500)),
        column("serial_number", String(500)),
        column("product_id", String(500)),
        column("product_family", String(5000)),
        column("product_subtype", String(500)),
        column("product_type", String(500)),
        column("equipment_type", String(500)),
        column("snmp_sys_location", String(500)),
        column("sw_type", String(500)),
        column("sw_version", String(500)),
        column("inventory", String(500)),
        column("segment", String(500)),
        column("collection_date", DateTime),
        column("inventory_source", String(500)),
        column("relationship", String(500)),
        column("notes_1", String(500)),
        column("notes_2", String(500)),
    )

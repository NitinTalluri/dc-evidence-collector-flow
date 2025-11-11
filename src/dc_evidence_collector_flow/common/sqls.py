import json
from datetime import datetime
from itertools import zip_longest
from sqlalchemy import Integer, String, text


def create_loader_transient_table(table_names):
    stmt = text("""
            CREATE OR REPLACE TRANSIENT TABLE identifier(:loader_table) (
            SERIAL_NUMBER VARCHAR
    """).bindparams(
        loader_table=table_names.loader_table
    )

    return stmt


def create_serial_transient_table(table_names):
    stmt = text("""            
            CREATE OR REPLACE TRANSIENT TABLE identifier(:serial_table) (
                SERIAL_NUMBER VARCHAR,
                BILL_TO_SITE_USE_ID DOUBLE,
                COVERED_STATUS VARCHAR,
                DUPLICATE_IB_FLAG VARCHAR,
                INSTALL_AT_SITE_USE_ID DOUBLE,
                INSTANCE_ID DOUBLE,
                INSTANCE_STATUS_DESC VARCHAR,
                INVENTORY_ITEM_ID DOUBLE,
                ITEM_NAME VARCHAR,
                ITEM_TYPE_FLAG VARCHAR,
                PARENT_INSTANCE_ID DOUBLE,
                PO_NUMBER VARCHAR,
                QUANTITY DOUBLE,
                SHIP_DATE TIMESTAMPNTZ,
                SHIP_TO_SITE_USE_ID DOUBLE,
                SO_NUMBER VARCHAR
            )
            AS SELECT
                NVL(t.serial_number, ib.dup_serial_number)  as serial_number,
                ib.bill_to_site_use_id,
                ib.covered_status,
                ib.duplicate_ib_flag,
                ib.install_at_site_use_id,
                ib.instance_id,
                ib.instance_status_desc,
                ib.inventory_item_id,
                ib.item_name,
                ib.item_type_flag,
                ib.parent_instance_id,
                ib.po_number,
                ib.quantity,
                ib.ship_date,
                ib.ship_to_site_use_id,
                ib.so_number
            FROM identifier(:loader_table) t
            LEFT JOIN EDW_SERVICE_ETL_DB.SS.CSF_XXCCS_DS_INSTANCE_DETAIL ib
            ON t.serial_number = NVL(ib.serial_number, ib.dup_serial_number)
            WHERE ib.EDWSF_SOURCE_DELETED_FLAG = 'N'
    """).bindparams(
        loader_table=table_names.loader_table,
        serial_table=table_names.serial_table,
    )

    return stmt


def insert_generator(data_src, table_names):
    stmt = text(
        """
        INSERT INTO identifier(:loader_table) (SERIAL_NUMBER)
        SELECT VALUE::VARCHAR AS SERIAL_NUMBER
        from table(flatten(parse_json(:json_data)))
        """
    )
    batch_size = 5000
    batched_serials = [
        list(filter(None, batch))
        for batch in zip_longest(*[iter(data_src)] * batch_size)
    ]
    for batch in batched_serials:
        param = json.dumps(batch, separators=(",", ":"))
        yield stmt.bindparams(
            loader_table=table_names.loader_table,
            json_data=param,
        )


def fetch_resolved_serials(table_names):
    stmt = text("""
            WITH resolved_instances AS (
            SELECT distinct t.instance_id,
             trx.serial_number
             from identifier(:engagement_tag_table) t
            join identifier(:serial_table) trx on ( trx.instance_id=t.instance_id)
            WHERE tag_id = 1411 and t.is_deleted = 'F'
            )
            SELECT resolved_instances.instance_id::BIGINT AS instance_id, 
            resolved_instances.serial_number AS serial_number
            FROM resolved_instances
    """).bindparams(
            engagement_tag_table=table_names.engagement_tag_table,
            serial_table=table_names.serial_table,
        ).columns(
            instance_id=Integer,
            serial_number=String,
    )

    return stmt


def fetch_unscoped_serials(table_names):
    stmt = text(
        """
        WITH SCOPED_SERIALS_CTE AS (
            SELECT DISTINCT serial_number FROM identifier(:prepped_table)
            WHERE serial_number IS NOT NULL
        ),
        VALID_SERIALS_CTE AS (
            SELECT DISTINCT serial_number FROM identifier(:serial_table)
            WHERE serial_number IS NOT NULL
            AND instance_id IS NOT NULL
        )
        SELECT serial_number FROM VALID_SERIALS_CTE
        MINUS SELECT serial_number FROM SCOPED_SERIALS_CTE
        """
    ).bindparams(
        prepped_table=table_names.prepped_table,
        serial_table=table_names.serial_table,
    )

    return stmt


def create_prepped_transient_table(table_names, dc_engagement_id):

    stmt = text("""
        CREATE OR REPLACE TRANSIENT TABLE identifier(:prepped_table) AS (
        WITH GUID_CTE  AS (
         WITH I_CTE as (
             SELECT DISTINCT GUID
             FROM CPS_BIA_BR.DATA_CANVAS_ENGAGEMENT_HDR_V
             WHERE uid = :dc_engagement_id
         ),PARTY_IDS_CTE as (
             SELECT DISTINCT trim(value)::BIGINT as party_id
             from I_CTE, LATERAL SPLIT_TO_TABLE(REPLACE(TRIM(I_CTE.GUID), ' ', ','), ',')
             WHERE TRIM(value) != ''
               and TRY_TO_NUMBER(TRIM(value)) IS NOT NULL
         )
         SELECT DISTINCT global_ultimate_id
         FROM EDW_MASTER_ETL_DB.SS.CRT_XXNGCR_DNM_RELATIONSHIPS REL
                  JOIN PARTY_IDS_CTE ON (PARTY_IDS_CTE.PARTY_ID = REL.PARTY_ID)
        ), 
        CONTRACTS_CTE as (
            SELECT try_to_number( CONTRACT_NUMBER)::BIGINT as CONTRACT_NUMBER
            FROM CPS_BIA_BR.DATA_CANVAS_CONTRACT_DATA_V
            WHERE replace(id,'CAM-','')::BIGINT = :dc_engagement_id
              AND try_to_number( CONTRACT_NUMBER) IS NOT NULL
        ),
        SERIALS_CTE as (
            SELECT * FROM identifier(:serial_table)
        ),
         PREPPED_DATA_CTE as
         (
             SELECT

                 SERIALS_CTE.instance_id,
                 -- NVL(ib.serial_number, ib.dup_serial_number) as serial_number, -- 125 , 334
                 SERIALS_CTE.serial_number,
                 SERIALS_CTE.duplicate_ib_flag,
                 -- NVL(ib.duplicate_ib_flag, 'N') as duplicate_ib_flag,  -- 50
                 SERIALS_CTE.item_name AS device_name,
                 --ib.item_name AS device_name, --85, 230

                 item.ib_product_type as product_type,--60, 325
                 NVL(cp.FIXED_PRODUCT_TYPE,NVL(item.ib_product_type,'Unknown')) as real_product_type,

                 item.PRODUCT_FAMILY_MFG_DESCR,-- 494 , 636
                 item.product_family_description, --111, 635
                 item.DESCRIPTION as product_description, -- 519, 316
                 item.product_family, --110 , 318
                 item.business_entity_name_top as architecture, --499 , 160
                 item.BUSINESS_ENTITY_DESC_TOP as  architecture_d,--497 , 161
                 item.SUB_BUSINESS_ENTITY_DESC_TOP as sub_architecture_d,--498 , 361
                 item.sub_business_entity_name_top as sub_architecture,--496 , 360
                 SERIALS_CTE.INSTANCE_STATUS_DESC as install_base_status,
                 --ib.INSTANCE_STATUS_DESC as install_base_status, --82 263

                 NVL(cvd_line.USD_PRICE_UNIT ,cvd_line.PRICE_UNIT) as usd_prorated_list_price, --504
                 NVL(cvd_line.USD_PRICE_UNIT ,cvd_line.PRICE_UNIT) * SERIALS_CTE.QUANTITY as usd_extended_list_price, -- 505
                 -- NVL(cvd_line.USD_PRICE_UNIT ,cvd_line.PRICE_UNIT) * ib.QUANTITY as usd_extended_list_price, -- 505
                 item.product_list_price, --113, 320
                 item.product_list_price_gpl_us as  global_product_list_price, --255, 587

                 SERIALS_CTE.so_number as product_so,
                 --ib.so_number as product_so, --323-147
                 SERIALS_CTE.po_number as product_po,
                 --ib.po_number as product_po, --597, 321
                 CPS_DSCI_ARCHIVE.FIX_DATES(SERIALS_CTE.ship_date) as ship_date_header, --132, 348
                 --CPS_DSCI_ARCHIVE.FIX_DATES(ib.ship_date) as ship_date_header, --132, 348
                 isite.SITE_USE_ID as installed_at_site_id, -- 61
                 isite.party_name  as installed_at_customer_name, --74
                 isite.address1 || ' ' || NVL (isite.address2, '') as installed_at_address_lines,--500, 265
                 isite.city as installed_at_city,--63
                 isite.COUNTRY as installed_at_country,--65
                 isite.postal_code as installed_at_postal_code, --75
                 isite.state as installed_at_state_province, --76
                 isite.gu_id as installed_at_gu_id,--68
                 isite.gu_name as installed_at_gu_name, -- 69

                 CPS_DSCI_ARCHIVE.FIX_DATES(item.last_date_of_support::date) as product_last_date_of_support_ldos, --89, 319

                 IFF(item.mapped_to_service_flag = 'YES WITH SPM', 'T', 'F') as  mapped_to_service_flag, --98, 293
                 --item.serviceable_product_flag,  --345 not replicated -- removed per Aaron request
                 CASE
                    WHEN SERIALS_CTE.item_type_flag  = 'S' THEN 'Standalone'
                    WHEN SERIALS_CTE.item_type_flag  = 'P' THEN 'Major'
                    WHEN SERIALS_CTE.item_type_flag  = 'C' THEN 'Minor'
                    END as Config_Type,
                 -- CASE
                 --     WHEN IB.item_type_flag  = 'S' THEN 'Standalone'
                 --     WHEN IB.item_type_flag  = 'P' THEN 'Major'
                 --     WHEN IB.item_type_flag  = 'C' THEN 'Minor'
                 --     END as Config_Type, -- 489, 195
                 ib_prnt.instance_id as parent_instance_id, --109
                 ib_prnt.serial_number AS parent_serial_number,


                 hdr_core.contract_number, --38
                 hdr_core.BILL_TO_CUSTOMER_NAME as contract_bill_to_customer_name, --33,
                 hdr_core.BILLTO_CR_PARTY_NAME as bill_to_party_name, --26, 395,
                 hdr_core.BILLTO_GU_NAME as contract_bill_to_customer_gu_name,--199, 36
                 hdr_core.bill_to_country as contract_bill_to_country,
                 hdr_core.service_line_name as  service_level, --128
                 cvd_line.line_number as product_coverage_line_number,--312
                 -- below suffers from 1:many
                 CPS_DSCI_ARCHIVE.FIX_DATES(cvd_line.START_DATE::date  ) as  product_coverage_start_date, -- 149 ,313
                 CPS_DSCI_ARCHIVE.FIX_DATES(cvd_line.END_DATE::date  )   as  product_coverage_end_date,  --52 , 403
                 CPS_DSCI_ARCHIVE.FIX_DATES(cvd_line.DATE_TERMINATED::date) as product_coverage_termination_date, --315,92

                 hdr_core.service_line_sts_code as service_level_status, --340, 608,
                 CASE
                     WHEN cvd_line.sts_code IS NOT NULL THEN cvd_line.sts_code
                     WHEN cvd_line.sts_code IS NULL
                         THEN
                         case when SERIALS_CTE.covered_status = 'A' then 'ACTIVE'
                         -- case when IB.covered_status = 'A' then 'ACTIVE'
                                 when SERIALS_CTE.covered_status = 'I' then 'EXPIRED'
                              -- when IB.covered_status = 'I' then 'EXPIRED'
                                  when SERIALS_CTE.covered_status = 'N' then 'NEVER COVERED'
                              -- when IB.covered_status = 'N' then 'NEVER COVERED'
                             end
                     ELSE 'NEVER COVERED'
                     END as product_coverage_status,
                 SERIALS_CTE.COVERED_STATUS,
                 -- IB.covered_status, --219 42
                 IFF(SERIALS_CTE.COVERED_STATUS = 'A', 'COVERED', 'UNCOVERED') as coverage_status,
                 -- IFF(ib.covered_status = 'A', 'COVERED', 'UNCOVERED') as coverage_status,

                 cvd_line.MAINTENANCE_SO_NUMBER, --96
                 cvd_line.maintenance_po_number, -- 492, 291

                 cvd_line.PRICE_NEGOTIATED, --495  637 alt location vs nasty cte
                 item.service_list_price as service_list_price_raw,--130 , 342
                 cvd_line.DNR_FLAG, --231 MCE only
                 -----------------------------------------------------------------
                 IFF(isite.gu_id  in          (select global_ultimate_id from GUID_CTE), 'Y', 'N') as is_guid,
                 IFF(hdr_core.contract_number::BIGINT in ( select  CONTRACT_NUMBER from CONTRACTS_CTE), 'Y', 'N') as is_contract,
                 IFF(SERIALS_CTE.INSTANCE_STATUS_DESC = 'Latest-INSTALLED', 'Y', 'N') as is_good_status,
                 -- IFF(ib.INSTANCE_STATUS_DESC = 'Latest-INSTALLED', 'Y', 'N') as is_good_status,
                 IFF(cvd_line.MAINTENANCE_SO_NUMBER is not null, 'Y', 'N') as has_mso ,
                 -----------------------------------------------------------------
                 row_number() over ( partition by SERIALS_CTE.INSTANCE_ID order by cvd_line.COVERED_LINE_ID  desc) as orderv_current
                 -- row_number() over ( partition by ib.INSTANCE_ID order by cvd_line.COVERED_LINE_ID  desc) as orderv_current
                FROM SERIALS_CTE
                    -- JOIN EDW_SERVICE_ETL_DB.SS.CSF_XXCCS_DS_INSTANCE_DETAIL ib on
                    -- (NVL(ib.serial_number, ib.dup_serial_number)=SERIALS_CTE.serial_number)
                      join EDW_SERVICE_ETL_DB.SS.CSF_XXCCS_DS_SITE_GU_DENORM isite on
                    (
                        SERIALS_CTE.install_at_site_use_id = isite.site_use_id
                            --ib.install_at_site_use_id = isite.site_use_id
                        and
                            NVL(isite.EDWSF_SOURCE_DELETED_FLAG,'N') = 'N'
                        and          
                            isite.site_use_code = 'SHIP_TO'
                    )
                    left join CPS_DSCI_ARCHIVE.CORRECTED_PIDS cp on (SERIALS_CTE.ITEM_NAME=cp.ITEM_NAME)
                    --left join CPS_DSCI_ARCHIVE.CORRECTED_PIDS cp on (ib.ITEM_NAME=cp.ITEM_NAME)
                    left join EDW_SERVICE_ETL_DB.ss.CSF_XXCCS_DS_CVDPRDLINE_DETAIL cvd_line on
                    (
                             SERIALS_CTE.INSTANCE_ID = cvd_line.INSTANCE_ID
                             --ib.INSTANCE_ID  = cvd_line.INSTANCE_ID  --NOT mce but live c3
                         and
                             NVL(cvd_line.EDWSF_SOURCE_DELETED_FLAG,'N') = 'N'
                    )
                    left join EDW_SERVICE_ETL_DB.SS.CSF_XXCCS_DS_SAHDR_CORE hdr_core  on
                    (
                             cvd_line.contract_id = hdr_core.contract_id and cvd_line.service_line_id = hdr_core.service_line_id
                         and
                             NVL(hdr_core.EDWSF_SOURCE_DELETED_FLAG,'N') = 'N'
                    )
                    left join EDW_SERVICE_ETL_DB.SS.CSF_XXCCS_DS_SAIB_ITEMS item on
                    (
                        item.INVENTORY_ITEM_ID = SERIALS_CTE.INVENTORY_ITEM_ID
                             -- item.INVENTORY_ITEM_ID = ib.inventory_item_id
                         and
                             NVL(item.EDWSF_SOURCE_DELETED_FLAG,'N') = 'N'
                    )
                    --ship_to_site_use_id -> ship tp  and          site.site_use_code = 'SHIP_TO'
                    left join EDW_SERVICE_ETL_DB.SS.CSF_XXCCS_DS_SITE_GU_DENORM st_site on
                    (
                        SERIALS_CTE.ship_to_site_use_id = st_site.site_use_id
                             --ib.ship_to_site_use_id = st_site.site_use_id
                         and
                             NVL(st_site.EDWSF_SOURCE_DELETED_FLAG,'N') = 'N'
                         and          st_site.site_use_code = 'SHIP_TO'
                    )
                    --bill_to_site_use_id -> bill to  and          site.site_use_code = 'BILL_TO'
                    left join EDW_SERVICE_ETL_DB.SS.CSF_XXCCS_DS_SITE_GU_DENORM bt_site on
                    (
                        SERIALS_CTE.bill_to_site_use_id = bt_site.site_use_id
                             --ib.bill_to_site_use_id = bt_site.site_use_id
                         and
                             NVL(bt_site.EDWSF_SOURCE_DELETED_FLAG,'N') = 'N'
                         and          bt_site.site_use_code = 'BILL_TO'
                    )
                    -- LEFT JOIN EDW_SERVICE_ETL_DB.SS.CSF_XXCCS_DS_INSTANCE_DETAIL ib_prnt on
                    LEFT JOIN SERIALS_CTE AS ib_prnt on SERIALS_CTE.parent_instance_id = ib_prnt.instance_id
                )
         SELECT * from PREPPED_DATA_CTE where orderv_current = 1
        )  
    """).bindparams(
        prepped_table=table_names.prepped_table,
        serial_table=table_names.serial_table,
        dc_engagement_id=dc_engagement_id,
    )

    return stmt


def create_resolved_transient_table(table_names):

    stmt = text("""
        CREATE OR REPLACE TRANSIENT TABLE identifier(:resolved_table) AS  -- this is the set that ranks the options of multis we are going to send 1411s at some point
        SELECT * ,
                IFF(is_guid = 'Y', .6, 0) + IFF(is_contract = 'Y', .2, 0) + IFF(has_mso = 'Y', .1, 0) + IFF(is_good_status = 'Y', .1, -.1) as score,
                row_number() over ( partition by serial_number order by score desc) as score_rank,
                -- If a partition has more than one row, flag it as a multi, otherwise, flag it as a single
                IFF(count(*) over (partition by serial_number) > 1, 'Y', 'N') as is_multi
        FROM identifier(:prepped_table) prepped
        -- Remove any that we don't have a serial number for
        WHERE prepped.instance_id IS NOT NULL
        and SERIAL_NUMBER not in (
            WITH resolved_instances AS
                (
                SELECT distinct instance_id from identifier(:engagement_tag_table)
                WHERE tag_id = 1411 and is_deleted = 'F'
                ORDER BY instance_id
                )
                    SELECT distinct serial_number AS serial_number
                        FROM resolved_instances
                        LEFT JOIN identifier(:prepped_table) ss
                        ON ss.instance_id = resolved_instances.instance_id
                        where  ss.serial_number is not null
            )
    """).bindparams(
        resolved_table=table_names.resolved_table,
        prepped_table=table_names.prepped_table,
        engagement_tag_table=table_names.engagement_tag_table,
    )

    return stmt


def fetch_unknown_serials(table_names):
    stmt = text("""
            SELECT serial_number
            FROM identifier(:serial_table)
            WHERE instance_id IS NULL
    """).bindparams(
        serial_table=table_names.serial_table,
    )

    return stmt


def get_resolved_serials(table_names):
    stmt = text("""
            WITH parent_groups AS (
                SELECT PARENT_INSTANCE_ID
                FROM IDENTIFIER(:resolved_table)
                WHERE PARENT_INSTANCE_ID IS NOT NULL
                GROUP BY SERIAL_NUMBER, PARENT_INSTANCE_ID
                HAVING COUNT(*) > 1 AND MIN(SCORE_RANK) = 1
            )
            SELECT a.*,
            CASE
                WHEN a.PARENT_INSTANCE_ID IN (SELECT PARENT_INSTANCE_ID FROM parent_groups)
            THEN 'multi_same_parent'
            ELSE 'multi_resolved'
            END AS _multi_group_label
            FROM IDENTIFIER(:resolved_table) AS a
    """).bindparams(
        resolved_table=table_names.resolved_table,
    )

    return stmt


def drop_table(table):
    stmt = text("""
            DROP TABLE IF EXISTS identifier(:table)
    """).bindparams(
        table=table
    )

    return stmt


def insert_statement(file_metadata, settings):
    stmt = text("""
            INSERT INTO DC_EVIDENCE_COLLECTOR_HDR(
                request_id,
                create_dtm,
                created_by,
                file_name_id,
                effective_date,
                source,
                note,
                dc_engagement_id
            )
            values (
                :request_id,
                CURRENT_TIMESTAMP,
                :created_by,
                :file_name_id,
                :effective_date,
                :source,
                :note,
                :dc_engagement_id
            )
    """).bindparams(
        request_id=settings.request_id,
        created_by=settings.requested_by,
        file_name_id=file_metadata.file_name_id,
        effective_date=file_metadata.effective_date,
        source=file_metadata.source,
        note=file_metadata.note,
        dc_engagement_id=settings.dc_engagement_id,
    )

    return stmt


def call_store_proc():
    stmt = text("CALL TAG_INSTANCES_11(:payload)")

    return stmt
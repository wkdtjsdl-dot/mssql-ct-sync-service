package com.idrsys.ailis.ctsync.application.sync.handler

import com.idrsys.ailis.ctsync.adapter.persistence.PgLookupRepository
import com.idrsys.ailis.ctsync.adapter.persistence.PgUpsertExecutor

import com.idrsys.ailis.ctsync.application.sync.TableSyncHandler
import com.idrsys.ailis.ctsync.infrastructure.transform.CtTypeTransformer
import org.springframework.stereotype.Component
import java.time.LocalDateTime

/**
 * ProgCompPriceExtra (MSSQL) → sales_scm.scs_cust_charge (PG)
 *
 * MSSQL PK: (CompCode, OrderCode, CompPriceExtraBeginDate, CompPriceExtraEndDate)
 * PG UNIQUE: (cust_cd, apply_start_dt, tst_cd) — EndDate 미포함
 *
 * 중복 처리: 같은 (cust_cd, apply_start_dt, tst_cd) conflict 시 apply_end_dt 큰 것 우선
 *   → DO UPDATE WHERE apply_end_dt < EXCLUDED.apply_end_dt
 *
 * ReviewProgCompPriceExtra LEFT JOIN 미사용 (CDC topic 미등록):
 *   appr_info_no, curr_appr_seq, appr_lvl_cd → null
 *   appr_subms_emp_no/dtime → ProgCompPriceExtra.EditorMemberID/EditTime 대체
 *
 * BeginDate > EndDate인 행 스킵 (데이터 오류)
 */
@Component
class ProgCompPriceExtraSyncHandler(
    private val executor: PgUpsertExecutor,
    private val lookup: PgLookupRepository,
    private val transformer: CtTypeTransformer
) : TableSyncHandler {

    override val mssqlTableName = "ProgCompPriceExtra"
    override val mssqlPkColumns = listOf("CompCode", "OrderCode", "CompPriceExtraBeginDate", "CompPriceExtraEndDate")
    override val targetSchema = "sales_scm"
    override val targetTable = "scs_cust_charge"
    override val pkColumns = listOf("cust_charge_id")
    

    override suspend fun upsert(row: Map<String, Any?>) {
        val custChargeId  = (row["CompPriceExtraID"] as? String)?.lowercase() ?: return
        val custCd        = row["CompCode"] as? String ?: return
        val tstCd         = row["OrderCode"] as? String ?: return
        val applyStartDt  = transformer.toLocalDate(row["CompPriceExtraBeginDate"]) ?: return
        val applyEndDt    = transformer.toLocalDate(row["CompPriceExtraEndDate"]) ?: return

        // BeginDate > EndDate 데이터 오류 스킵
        if (applyStartDt > applyEndDt) return

        val custMstId = lookup.findCustMstId(custCd)
        val now       = LocalDateTime.now()
        val editDtime = transformer.epochMillisToLocalDateTime(row["EditTime"]) ?: now
        val editorId  = row["EditorMemberID"] as? String ?: "CT_SYNC"

        val mapped = mapOf(
            "cust_charge_id"      to custChargeId,
            "cust_mst_id"         to custMstId,
            "cust_cd"             to custCd,
            "apply_start_dt"      to applyStartDt,
            "apply_end_dt"        to applyEndDt,
            "tst_cd"              to tstCd,
            "crcy_cd"             to "CRCY_KRW",
            "stnd_price"          to null,
            "special_charge"      to (transformer.toDouble(row["CompPriceExtraContractPrice"]) ?: 0.0),
            "supval"              to (transformer.toDouble(row["ExtraSupplyPrice"]) ?: 0.0),
            "addtax"              to (transformer.toDouble(row["ExtraAdditionalTax"]) ?: 0.0),
            "remark"              to row["CompPriceExtraDescription"],
            "appr_info_no"        to null,
            "curr_appr_seq"       to null,
            "appr_subms_emp_no"   to editorId,
            "appr_subms_dtime"    to editDtime,
            "last_appr_stat_cd"   to "LAST_C",
            "appr_lvl_cd"         to null,
            "creator"             to "CT_SYNC",
            "create_dtime"        to now,
            "updater"             to editorId,
            "update_dtime"        to editDtime,
        )
        executor.upsert(
            schema               = targetSchema,
            table                = targetTable,
            pkColumns            = listOf("cust_cd", "apply_start_dt", "tst_cd"),
            row                  = mapped,
            updateExcludeColumns = setOf("cust_charge_id", "creator", "create_dtime"),
            updateCondition      = "scs_cust_charge.\"apply_end_dt\" < EXCLUDED.\"apply_end_dt\""
        )
    }

    override suspend fun delete(row: Map<String, Any?>) {
        val custChargeId = (row["CompPriceExtraID"] as? String)?.lowercase() ?: return
        executor.delete(
            targetSchema, targetTable, pkColumns,
            mapOf("cust_charge_id" to custChargeId)
        )
    }
}

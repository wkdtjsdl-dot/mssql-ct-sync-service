package com.idrsys.ailis.ctsync.application.sync.handler

import com.idrsys.ailis.ctsync.adapter.persistence.PgUpsertExecutor

import com.idrsys.ailis.ctsync.application.sync.TableSyncHandler
import com.idrsys.ailis.ctsync.infrastructure.transform.CtTypeTransformer
import org.springframework.stereotype.Component
import java.time.LocalDateTime

/**
 * ProgCompOrderChange (MSSQL) → tst_scm.rbs_amt_chg (PG)
 *
 * MSSQL PK: (LabRegDate, LabRegNo, OrderCode)
 * PG UNIQUE: (tst_req_dt, tst_req_no, tst_cd)
 *
 * price_change_cd: ASIS 코드 → TOBE 코드 변환 (tst_scm_rbs_amt_chg_change_code 프로시저 기준)
 *                 이미 TOBE 코드('CCRS_' 포함)인 경우 그대로 사용
 * appr_info_no: ASIS/TOBE 결재 체계 상이 → INSERT 시만 ApprovalLevel 매핑,
 *               UPDATE 시 기존 PG 값 유지 (updateExcludeColumns)
 *               CDC 시작 후 백업값으로 한 번 복원 필요
 * before/after_supval/addtax: MSSQL에 없는 필드, 0 고정
 */
@Component
class ProgCompOrderChangeSyncHandler(
    private val executor: PgUpsertExecutor,
    private val transformer: CtTypeTransformer
) : TableSyncHandler {

    override val mssqlTableName = "ProgCompOrderChange"
    override val mssqlPkColumns = listOf("LabRegDate", "LabRegNo", "OrderCode")
    override val targetSchema = "tst_scm"
    override val targetTable = "rbs_amt_chg"
    override val pkColumns = listOf("tst_req_dt", "tst_req_no", "tst_cd")
    

    override suspend fun upsert(row: Map<String, Any?>) {
        val amtChgId  = (row["ProgCompOrderChangeID"] as? String)?.lowercase() ?: return
        val tstReqDt  = transformer.toLocalDate(row["LabRegDate"]) ?: return
        val tstReqNo  = (row["LabRegNo"] as? Number)?.toLong() ?: return
        val tstCd     = row["OrderCode"] as? String ?: return

        val approvalLevel = (row["ApprovalLevel"] as? Number)?.toInt()
        val isApprovalEnd = row["IsApprovalEnd"] as? Boolean
        val now = LocalDateTime.now()

        val mapped = mapOf(
            "amt_chg_id"          to amtChgId,
            "tst_req_dt"          to tstReqDt,
            "tst_req_no"          to tstReqNo,
            "tst_cd"              to tstCd,
            "before_change_price" to transformer.toDouble(row["OrderDefaultPrice"]),
            "after_change_price"  to transformer.toDouble(row["OrderChangePrice"]),
            "price_change_cd"     to mapPriceChangeCd(row["OrderChangeKind"] as? String),
            "tst_item_set_yn"     to ((row["IsOrderChangePrice"] as? Boolean) ?: false),
            "appr_info_no"        to mapApprInfoNo(approvalLevel),
            "appr_subms_emp_no"   to row["OrderChangeMemberID"],
            "appr_subms_dtime"    to transformer.epochMillisToLocalDateTime(row["OrderChangeTime"]),
            "curr_appr_seq"       to 1,
            "last_appr_stat_cd"   to when (isApprovalEnd) {
                false -> "LAST_I"
                true  -> "LAST_C"
                else  -> null
            },
            "appr_lvl_cd"         to (approvalLevel?.let { "APLV_$it" }),
            "old_tst_req_dt"      to null,
            "old_tst_req_no"      to null,
            "before_supval"       to 0,
            "before_addtax"       to 0,
            "after_supval"        to 0,
            "after_addtax"        to 0,
            "remark"              to row["OrderChangeMemo"],
            "creator"             to ((row["RegistMemberID"] as? String) ?: "CT_SYNC"),
            "create_dtime"        to (transformer.epochMillisToLocalDateTime(row["RegistTime"]) ?: now),
            "updater"             to ((row["RegistMemberID"] as? String) ?: "CT_SYNC"),
            "update_dtime"        to (transformer.epochMillisToLocalDateTime(row["RegistTime"]) ?: now),
        )
        executor.upsert(
            schema               = targetSchema,
            table                = targetTable,
            pkColumns            = pkColumns,
            row                  = mapped,
            updateExcludeColumns = setOf("amt_chg_id", "appr_info_no", "creator", "create_dtime")
        )
    }

    override suspend fun delete(row: Map<String, Any?>) {
        val tstReqDt = transformer.toLocalDate(row["LabRegDate"]) ?: return
        val tstReqNo = (row["LabRegNo"] as? Number)?.toLong() ?: return
        val tstCd    = row["OrderCode"] as? String ?: return

        executor.delete(
            targetSchema, targetTable, pkColumns,
            mapOf("tst_req_dt" to tstReqDt, "tst_req_no" to tstReqNo, "tst_cd" to tstCd)
        )
    }

    private fun mapApprInfoNo(approvalLevel: Int?): Long? = when (approvalLevel) {
        9, 0, 1, 8 -> 2L
        3          -> 1L
        else       -> null
    }

    private fun mapPriceChangeCd(raw: String?): String? = when (raw) {
        "001", "002", "003", "007", "01", "02", "04" -> "CCRS_1010"
        "008", "03"                                   -> "CCRS_2010"
        "004"                                         -> "CCRS_4020"
        "005"                                         -> "CCRS_5050"
        "006"                                         -> "CCRS_1050"
        "05", "A03", "B03", "B04"                     -> "CCRS_5040"
        "A01", "A02", "A05", "A06", "A10", "B05", "B10" -> "CCRS_5060"
        "A07"                                         -> "CCRS_5080"
        "A11", "A13", "B11"                           -> "CCRS_5010"
        "A16", "B16", "B17"                           -> "CCRS_5030"
        else                                          -> raw  // 이미 TOBE 코드 or null
    }
}

package com.idrsys.ailis.ctsync.application.sync.handler

import com.idrsys.ailis.ctsync.adapter.persistence.PgUpsertExecutor

import com.idrsys.ailis.ctsync.application.sync.TableSyncHandler
import com.idrsys.ailis.ctsync.infrastructure.transform.CtTypeTransformer
import org.springframework.stereotype.Component
import java.time.LocalDateTime

/**
 * ProgSendTotalSMSLog (MSSQL) → base_scm.cco_sms_log (PG)
 *
 * MSSQL PK: ProgSendTotalSMSLogID
 * PG PK: sm_log_id
 *
 * 마이그 스크립트 없음 — 오픈 전 TRUNCATE 후 CDC snapshot으로 전체 이력 동기화,
 * 이후 실시간 CDC 유지
 */
@Component
class ProgSendTotalSmsLogSyncHandler(
    private val executor: PgUpsertExecutor,
    private val transformer: CtTypeTransformer
) : TableSyncHandler {

    override val mssqlTableName = "ProgSendTotalSMSLog"
    override val mssqlPkColumns = listOf("ProgSendTotalSMSLogID")
    override val targetSchema = "base_scm"
    override val targetTable = "cco_sms_log"
    override val pkColumns = listOf("sm_log_id")
    

    override suspend fun upsert(row: Map<String, Any?>) {
        val smLogId  = (row["ProgSendTotalSMSLogID"] as? String)?.lowercase() ?: return
        val now      = LocalDateTime.now()
        val regDtime = transformer.epochMillisToLocalDateTime(row["RegistTime"]) ?: now
        val regId    = row["RegistMemberID"] as? String ?: "CT_SYNC"

        val mapped = mapOf(
            "sm_log_id"    to smLogId,
            "sms_send_no"  to (row["SMSSendNo"] as? String ?: return),
            "sms_recv_no"  to (row["SMSRecvNo"] as? String ?: ""),
            "sms_msg"      to row["SMSMessage"],
            "tst_req_dt"   to transformer.toLocalDate(row["LabRegDate"]),
            "tst_req_no"   to (row["LabRegNo"] as? Number)?.toLong(),
            "pat_nm"       to row["PatientName"],
            "cust_cd"      to row["CompCode"],
            "cust_nm"      to row["CompName"],
            "send_succ_yn" to (transformer.toBoolean(row["IsSended"]) ?: false),
            "err_msg"      to row["ErrorMessage"],
            "user_key"     to row["UserKey"],
            "creator"      to regId,
            "create_dtime" to regDtime,
            "updater"      to regId,
            "update_dtime" to regDtime,
        )
        executor.upsert(
            schema               = targetSchema,
            table                = targetTable,
            pkColumns            = pkColumns,
            row                  = mapped,
            updateExcludeColumns = setOf("creator", "create_dtime")
        )
    }

    override suspend fun delete(row: Map<String, Any?>) {
        val smLogId = (row["ProgSendTotalSMSLogID"] as? String)?.lowercase() ?: return
        executor.delete(
            targetSchema, targetTable, pkColumns,
            mapOf("sm_log_id" to smLogId)
        )
    }
}

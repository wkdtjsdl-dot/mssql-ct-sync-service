package com.idrsys.ailis.ctsync.application.sync.handler

import com.idrsys.ailis.ctsync.adapter.persistence.PgUpsertExecutor

import com.idrsys.ailis.ctsync.application.sync.TableSyncHandler
import com.idrsys.ailis.ctsync.infrastructure.transform.CtTypeTransformer
import org.springframework.stereotype.Component
import java.time.LocalDateTime

/**
 * LabReportCustom (MSSQL) → tst_scm.bts_ref_item (PG)
 *
 * MSSQL PK: (ReportCode, CustomCode)
 * PG UNIQUE: (tst_cd, ref_cd)
 *
 * estl_yn: IsCheckEmpty 사용 (migration proc의 'TRUE' 하드코딩과 달리 실제 값 반영)
 * sub-test 코드 필터 없음 — 전체 삽입 후 별도 쿼리로 검증
 */
@Component
class LabReportCustomSyncHandler(
    private val executor: PgUpsertExecutor,
    private val transformer: CtTypeTransformer
) : TableSyncHandler {

    override val mssqlTableName = "LabReportCustom"
    override val mssqlPkColumns = listOf("ReportCode", "CustomCode")
    override val targetSchema = "tst_scm"
    override val targetTable = "bts_ref_item"
    override val pkColumns = listOf("ref_item_id")
    

    override suspend fun upsert(row: Map<String, Any?>) {
        val refItemId = (row["ReportCustomID"] as? String)?.lowercase() ?: return
        val tstCd     = row["ReportCode"] as? String ?: return
        val refCd     = row["CustomCode"] as? String ?: return
        val now       = LocalDateTime.now()

        val mapped = mapOf(
            "ref_item_id"  to refItemId,
            "tst_cd"       to tstCd,
            "ref_cd"       to refCd,
            "estl_yn"      to (transformer.toBoolean(row["IsCheckEmpty"]) ?: false),
            "sort_order"   to (row["CustomSeqNo"] as? Number)?.toInt(),
            "creator"      to "CT_SYNC",
            "create_dtime" to now,
            "updater"      to "CT_SYNC",
            "update_dtime" to now,
        )
        executor.upsert(
            schema               = targetSchema,
            table                = targetTable,
            pkColumns            = listOf("tst_cd", "ref_cd"),
            row                  = mapped,
            updateExcludeColumns = setOf("ref_item_id", "creator", "create_dtime")
        )
    }

    override suspend fun delete(row: Map<String, Any?>) {
        val refItemId = (row["ReportCustomID"] as? String)?.lowercase() ?: return
        executor.delete(
            targetSchema, targetTable, pkColumns,
            mapOf("ref_item_id" to refItemId)
        )
    }
}

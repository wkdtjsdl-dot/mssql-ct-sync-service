package com.idrsys.ailis.ctsync.application.sync.handler

import com.idrsys.ailis.ctsync.adapter.persistence.PgUpsertExecutor

import com.idrsys.ailis.ctsync.application.sync.TableSyncHandler
import com.idrsys.ailis.ctsync.infrastructure.transform.CtTypeTransformer
import org.springframework.stereotype.Component
import java.time.LocalDateTime
import java.util.UUID

@Component
class LabTransTotalCustomDataSyncHandler(
    private val executor: PgUpsertExecutor,
    private val transformer: CtTypeTransformer
) : TableSyncHandler {

    override val mssqlTableName = "LabTransTotalCustomData"
    override val mssqlPkColumns = listOf("CLabRegDate", "CLabRegNo", "CustomCode")
    override val targetSchema = "tst_scm"
    override val targetTable = "rbs_ref_item"
    override val pkColumns = listOf("tst_req_dt", "tst_req_no", "ref_cd") // UNIQUE 제약 기준
    

    override suspend fun upsert(row: Map<String, Any?>) {
        val tstReqDt = transformer.toLocalDate(row["CLabRegDate"]) ?: return
        val tstReqNo = (row["CLabRegNo"] as? Number)?.toLong() ?: return
        val refCd    = row["CustomCode"] as? String ?: return
        val refCont  = row["CustomValue01"] as? String

        // 필터링: 빈값/0 스킵
        if (refCont.isNullOrBlank() || refCont == "0") return

        // 특정 예외 데이터 제외
        if (tstReqDt.toString() == "2021-10-20" && tstReqNo == 1719991L) return

        val now = LocalDateTime.now()
        val mapped = mapOf(
            "ref_item_id"  to UUID.randomUUID().toString(),
            "tst_req_dt"   to tstReqDt,
            "tst_req_no"   to tstReqNo,
            "ref_cd"       to refCd,
            "ref_cont"     to refCont,
            "creator"      to "CT_SYNC",
            "create_dtime" to now,
            "updater"      to "CT_SYNC",
            "update_dtime" to now,
        )
        executor.upsert(
            schema               = targetSchema,
            table                = targetTable,
            pkColumns            = pkColumns,
            row                  = mapped,
            updateExcludeColumns = setOf("ref_item_id") // INSERT 시만 생성, UPDATE 시 유지
        )
    }

    override suspend fun delete(row: Map<String, Any?>) {
        val tstReqDt = transformer.toLocalDate(row["CLabRegDate"]) ?: return
        val tstReqNo = (row["CLabRegNo"] as? Number)?.toLong() ?: return
        val refCd    = row["CustomCode"] as? String ?: return

        executor.delete(
            targetSchema, targetTable, pkColumns,
            mapOf("tst_req_dt" to tstReqDt, "tst_req_no" to tstReqNo, "ref_cd" to refCd)
        )
    }
}

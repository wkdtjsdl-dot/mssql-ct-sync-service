package com.idrsys.ailis.ctsync.application.sync.handler

import com.idrsys.ailis.ctsync.adapter.persistence.PgUpsertExecutor

import com.idrsys.ailis.ctsync.application.sync.TableSyncHandler
import com.idrsys.ailis.ctsync.infrastructure.transform.CtTypeTransformer
import org.springframework.stereotype.Component
import java.time.LocalDateTime

/**
 * LabRegResult (MSSQL) → tst_scm.tbs_tst_sub_rst (PG)
 *
 * MSSQL PK: (LabRegDate, LabRegNo, OrderCode, TestCode, TestSubCode)
 * PG UNIQUE: (tst_req_dt, tst_req_no, tst_cd, tst_sub_cd) — OrderCode = TestCode 항상 동일, 무시
 *
 * 필터: TestResult01 null/blank 스킵
 * tst_sub_rst_id = LabRegResultID — INSERT 시에만 사용, UPDATE 시 유지
 */
@Component
class LabRegResultSyncHandler(
    private val executor: PgUpsertExecutor,
    private val transformer: CtTypeTransformer
) : TableSyncHandler {

    override val mssqlTableName = "LabRegResult"
    override val mssqlPkColumns = listOf("LabRegDate", "LabRegNo", "OrderCode", "TestCode", "TestSubCode")
    override val targetSchema = "tst_scm"
    override val targetTable = "tbs_tst_sub_rst"
    override val pkColumns = listOf("tst_req_dt", "tst_req_no", "tst_cd", "tst_sub_cd")
    

    override suspend fun upsert(row: Map<String, Any?>) {
        val tstRst = row["TestResult01"] as? String
        if (tstRst.isNullOrBlank()) return

        val tstReqDt = transformer.toLocalDate(row["LabRegDate"]) ?: return
        val tstReqNo = (row["LabRegNo"] as? Number)?.toLong() ?: return
        val tstCd    = row["TestCode"] as? String ?: return
        val tstSubCd = row["TestSubCode"] as? String ?: return

        val mapped = mapOf(
            "tst_sub_rst_id" to (row["LabRegResultID"] as? String),
            "tst_req_dt"     to tstReqDt,
            "tst_req_no"     to tstReqNo,
            "tst_cd"         to tstCd,
            "tst_sub_cd"     to tstSubCd,
            "tst_rst"        to tstRst,
            "before_tst_yn"  to (transformer.toBoolean(row["IsFindBeforeTest"]) ?: false),
            "before_tst_dt"  to transformer.toLocalDate(row["BeforeTestDate"]),
            "before_tst_rst" to row["BeforeTestResult01"],
            "creator"        to "CT_SYNC",
            "create_dtime"   to LocalDateTime.now(),
            "updater"        to (row["EditorMemberID"] as? String ?: "SYSTEM"),
            "update_dtime"   to (transformer.epochMillisToLocalDateTime(row["EditTime"]) ?: LocalDateTime.now()),
        )
        executor.upsert(
            schema               = targetSchema,
            table                = targetTable,
            pkColumns            = pkColumns,
            row                  = mapped,
            updateExcludeColumns = setOf("tst_sub_rst_id", "creator", "create_dtime")
        )
    }

    override suspend fun delete(row: Map<String, Any?>) {
        val tstReqDt = transformer.toLocalDate(row["LabRegDate"]) ?: return
        val tstReqNo = (row["LabRegNo"] as? Number)?.toLong() ?: return
        val tstCd    = row["TestCode"] as? String ?: return
        val tstSubCd = row["TestSubCode"] as? String ?: return

        executor.delete(
            targetSchema, targetTable, pkColumns,
            mapOf(
                "tst_req_dt" to tstReqDt,
                "tst_req_no" to tstReqNo,
                "tst_cd"     to tstCd,
                "tst_sub_cd" to tstSubCd
            )
        )
    }
}

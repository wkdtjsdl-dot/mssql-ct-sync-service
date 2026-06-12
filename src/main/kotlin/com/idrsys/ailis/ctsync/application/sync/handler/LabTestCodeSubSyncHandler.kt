package com.idrsys.ailis.ctsync.application.sync.handler

import com.idrsys.ailis.ctsync.adapter.persistence.PgLookupRepository
import com.idrsys.ailis.ctsync.adapter.persistence.PgUpsertExecutor

import com.idrsys.ailis.ctsync.application.sync.TableSyncHandler
import com.idrsys.ailis.ctsync.infrastructure.transform.CtTypeTransformer
import org.springframework.stereotype.Component
import java.time.LocalDateTime

/**
 * LabTestCode (MSSQL, IsTestSub=true) → tst_scm.bts_item_sub (PG)
 *
 * LabTestCodeSyncHandler, LabTestCodeDeptSyncHandler와 동일 토픽 구독 (fan-out)
 * MSSQL PK: TestCodeID → item_sub_id (lowercase)
 * PG UNIQUE: (tst_cd, tst_sub_cd)
 *
 * tst_cd = LEFT(TestCode, 4) — 부모 검사코드
 * tst_sub_cd = TestCode — 부속코드 전체
 *
 * bts_item_sub_hst: CDC에서 미처리 (제외)
 * bts_item.tst_sub_yn 연동:
 *   - upsert → TRUE
 *   - delete → remaining 없으면 FALSE
 */
@Component
class LabTestCodeSubSyncHandler(
    private val executor: PgUpsertExecutor,
    private val lookup: PgLookupRepository,
    private val transformer: CtTypeTransformer
) : TableSyncHandler {

    override val mssqlTableName = "LabTestCode"
    override val mssqlPkColumns = listOf("TestCodeID")
    override val targetSchema = "tst_scm"
    override val targetTable = "bts_item_sub"
    override val pkColumns = listOf("item_sub_id")
    

    override suspend fun upsert(row: Map<String, Any?>) {
        if ((row["IsTestSub"] as? Boolean) != true) return

        val itemSubId    = (row["TestCodeID"] as? String)?.lowercase() ?: return
        val tstSubCd     = row["TestCode"] as? String ?: return
        val parentTstCd  = tstSubCd.take(4)
        val now          = LocalDateTime.now()

        val mapped = mapOf(
            "item_sub_id"          to itemSubId,
            "tst_cd"               to parentTstCd,
            "tst_sub_cd"           to tstSubCd,
            "start_dt"             to (transformer.toLocalDate(row["TestBeginDate"]) ?: return),
            "end_dt"               to (transformer.toLocalDate(row["TestEndDate"]) ?: return),
            "use_yn"               to ((row["IsTestUse"] as? Boolean) ?: false),
            "tst_sub_nm"           to (row["TestDisplayName"] as? String ?: return),
            "tst_sub_abbr_nm"      to (row["TestShortName"] as? String ?: return),
            "tst_sub_eng_nm"       to (row["TestDisplayName"] as? String ?: return),
            "tst_sub_eng_abbr_nm"  to (row["TestShortName"] as? String ?: return),
            "tst_sub_int_nm"       to (row["TestShortName"] as? String),
            "rst_type_short_yn"    to true,
            "rst_type_long_yn"     to true,
            "rst_type_file_yn"     to true,
            "rst_type_url_yn"      to true,
            "ref_val"              to "",
            "eng_ref_val"          to "",
            "creator"              to "CT_SYNC",
            "create_dtime"         to now,
            "updater"              to ((row["EditorMemberID"] as? String) ?: "CT_SYNC"),
            "update_dtime"         to (transformer.epochMillisToLocalDateTime(row["EditTime"]) ?: now),
        )
        executor.upsert(
            schema               = targetSchema,
            table                = targetTable,
            pkColumns            = listOf("tst_cd", "tst_sub_cd"),
            row                  = mapped,
            updateExcludeColumns = setOf("item_sub_id", "creator", "create_dtime")
        )

        // bts_item.tst_sub_yn = TRUE
        executor.update(
            schema      = "tst_scm",
            table       = "bts_item",
            setClauses  = mapOf("tst_sub_yn" to true),
            whereClauses = mapOf("tst_cd" to parentTstCd)
        )
    }

    override suspend fun delete(row: Map<String, Any?>) {
        val itemSubId   = (row["TestCodeID"] as? String)?.lowercase() ?: return
        val tstSubCd    = row["TestCode"] as? String ?: return
        val parentTstCd = tstSubCd.take(4)

        executor.delete(
            targetSchema, targetTable, pkColumns,
            mapOf("item_sub_id" to itemSubId)
        )

        // 남은 sub-item 없으면 bts_item.tst_sub_yn = FALSE
        if (!lookup.hasSubItems(parentTstCd)) {
            executor.update(
                schema       = "tst_scm",
                table        = "bts_item",
                setClauses   = mapOf("tst_sub_yn" to false),
                whereClauses = mapOf("tst_cd" to parentTstCd)
            )
        }
    }
}

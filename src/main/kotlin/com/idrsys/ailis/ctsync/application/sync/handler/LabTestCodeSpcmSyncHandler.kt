package com.idrsys.ailis.ctsync.application.sync.handler

import com.idrsys.ailis.ctsync.adapter.persistence.PgUpsertExecutor

import com.idrsys.ailis.ctsync.application.sync.TableSyncHandler
import com.idrsys.ailis.ctsync.infrastructure.transform.CtTypeTransformer
import org.springframework.stereotype.Component
import java.time.LocalDateTime

/**
 * LabTestCode (MSSQL, IsTestSub=false) → tst_scm.bts_spcm (PG)
 *
 * LabTestCodeSyncHandler, LabTestCodeDeptSyncHandler, LabTestCodeSubSyncHandler와 동일 토픽 구독 (fan-out)
 * MSSQL PK: TestCodeID → spcm_id (lowercase)
 * PG UNIQUE: (tst_cd, spcm_cd)
 *
 * take_qnty: SampleMinValue=0 && SampleMaxValue=0 → "", 아니면 "X.X ~ Y.Y unit"
 * caution: Precautions에 '검체' 포함 시만 세팅
 * eng_desc: SampleGetMethod 사용 (SampleDescription 아님)
 */
@Component
class LabTestCodeSpcmSyncHandler(
    private val executor: PgUpsertExecutor,
    private val transformer: CtTypeTransformer
) : TableSyncHandler {

    override val mssqlTableName = "LabTestCode"
    override val mssqlPkColumns = listOf("TestCodeID")
    override val targetSchema = "tst_scm"
    override val targetTable = "bts_spcm"
    override val pkColumns = listOf("spcm_id")
    

    override suspend fun upsert(row: Map<String, Any?>) {
        if ((row["IsTestSub"] as? Boolean) == true) return

        val spcmId  = (row["TestCodeID"] as? String)?.lowercase() ?: return
        val tstCd   = row["TestCode"] as? String ?: return
        val spcmCd  = row["SampleCode"] as? String ?: return
        val now     = LocalDateTime.now()

        val minVal     = transformer.toDouble(row["SampleMinValue"]) ?: 0.0
        val maxVal     = transformer.toDouble(row["SampleMaxValue"]) ?: 0.0
        val unit       = row["SampleUnit"] as? String ?: ""
        val takeQnty   = formatTakeQnty(minVal, maxVal, unit)
        val precautions = row["Precautions"] as? String
        val caution    = if (precautions?.contains("검체") == true) precautions else ""

        val mapped = mapOf(
            "spcm_id"         to spcmId,
            "tst_cd"          to tstCd,
            "spcm_cd"         to spcmCd,
            "sort_order"      to 0,
            "estl_yn"         to true,
            "take_qnty"       to takeQnty,
            "eng_take_qnty"   to takeQnty,
            "use_qnty"        to "",
            "eng_use_qnty"    to "",
            "strg_method"     to row["SampleStorageMethod"],
            "eng_strg_method" to row["SampleStorageMethod"],
            "spcm_stbl"       to row["SampleStability"],
            "eng_spcm_stbl"   to row["SampleStability"],
            "take_method"     to row["SampleGetMethod"],
            "eng_take_method" to row["SampleGetMethod"],
            "spcm_desc"       to row["SampleDescription"],
            "eng_desc"        to row["SampleGetMethod"],
            "caution"         to caution,
            "eng_caution"     to caution,
            "spcm_cntn_cd"    to row["SampleBottleCode"],
            "creator"         to "CT_SYNC",
            "create_dtime"    to now,
            "updater"         to ((row["EditorMemberID"] as? String) ?: "CT_SYNC"),
            "update_dtime"    to (transformer.epochMillisToLocalDateTime(row["EditTime"]) ?: now),
        )
        executor.upsert(
            schema               = targetSchema,
            table                = targetTable,
            pkColumns            = listOf("tst_cd", "spcm_cd"),
            row                  = mapped,
            updateExcludeColumns = setOf("spcm_id", "creator", "create_dtime")
        )
    }

    override suspend fun delete(row: Map<String, Any?>) {
        val spcmId = (row["TestCodeID"] as? String)?.lowercase() ?: return
        executor.delete(
            targetSchema, targetTable, pkColumns,
            mapOf("spcm_id" to spcmId)
        )
    }

    private fun formatTakeQnty(min: Double, max: Double, unit: String): String {
        if (min == 0.0 && max == 0.0) return ""
        return "%.1f ~ %.1f %s".format(min, max, unit).trim()
    }
}

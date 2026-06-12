package com.idrsys.ailis.ctsync.application.sync.handler

import com.idrsys.ailis.ctsync.adapter.persistence.PgUpsertExecutor

import com.idrsys.ailis.ctsync.application.sync.TableSyncHandler
import com.idrsys.ailis.ctsync.infrastructure.transform.CtTypeTransformer
import org.springframework.stereotype.Component
import java.time.LocalDateTime

/**
 * LabTestCode (MSSQL) → tst_scm.bts_item (PG)
 *
 * MSSQL PK: TestCode
 * PG PK: tst_cd (= TestCode)
 *
 * 필터: IsTestSub = true 스킵 (부속코드)
 * tst_desc/tst_eng_desc = null (d_inspct_info LEFT JOIN 무시)
 * tst_large_cate_cd: TestStatisticCode → TC_xx 변환
 * tst_method_cd: MethodCode → TM_xxx 변환, 이미 TOBE 코드면 그대로
 * tst_dayweek: TestScheduleDescription → YYYYYYY 패턴 변환
 */
@Component
class LabTestCodeSyncHandler(
    private val executor: PgUpsertExecutor,
    private val transformer: CtTypeTransformer
) : TableSyncHandler {

    override val mssqlTableName = "LabTestCode"
    override val mssqlPkColumns = listOf("TestCodeID")
    override val targetSchema = "tst_scm"
    override val targetTable = "bts_item"
    override val pkColumns = listOf("tst_cd")
    

    private val amtAdjCodes = setOf("CCCC", "SSSS", "R0032401")

    override suspend fun upsert(row: Map<String, Any?>) {
        if ((row["IsTestSub"] as? Boolean) == true) return

        val tstCd              = row["TestCode"] as? String ?: return
        val testStatisticCode  = row["TestStatisticCode"] as? String ?: ""
        val methodCode         = row["MethodCode"] as? String
        val scheduleDesc       = row["TestScheduleDescription"] as? String
        val now                = LocalDateTime.now()

        val mapped = mapOf(
            "tst_cd"              to tstCd,
            "tst_sub_yn"          to false,
            "tst_large_cate_cd"   to mapLargeCate(testStatisticCode),
            "tst_medium_cate_cd"  to testStatisticCode,
            "start_dt"            to transformer.toLocalDate(row["TestBeginDate"]),
            "end_dt"              to transformer.toLocalDate(row["TestEndDate"]),
            "use_yn"              to ((row["IsTestUse"] as? Boolean) ?: false),
            "req_poss_yn"         to ((row["IsNotDemand"] as? Boolean)?.not() ?: true),
            "web_kor_yn"          to !tstCd.startsWith("O"),
            "web_eng_yn"          to tstCd.startsWith("O"),
            "amt_adj_yn"          to (tstCd in amtAdjCodes),
            "tst_nm"              to (row["TestDisplayName"] as? String ?: return),
            "tst_abbr_nm"         to (row["TestShortName"] as? String ?: return),
            "tst_eng_nm"          to (row["TestDisplayName"] as? String),
            "tst_eng_abbr_nm"     to (row["TestShortName"] as? String),
            "tst_int_nm"          to (row["TestShortName"] as? String),
            "rst_type_short_yn"   to true,
            "rst_type_long_yn"    to true,
            "rst_type_file_yn"    to true,
            "rst_type_url_yn"     to true,
            "disease_cd"          to "",
            "tst_method_cd"       to mapMethodCd(methodCode),
            "ref_val"             to "",
            "eng_ref_val"         to "",
            "clnc_sgnf"           to row["TestDescription"],
            "eng_clnc_sgnf"       to row["TestDescription"],
            "tst_desc"            to null,
            "tst_eng_desc"        to null,
            "tst_dayweek"         to mapDayweek(scheduleDesc),
            "tst_tatday"          to (row["TestTATDay"] as? Number)?.toInt(),
            "insu_apply_cd"       to row["IsInsureApply"],
            "insu_cd"             to row["InsureCode"],
            "insu_cate_no"        to row["InsureClassNo"],
            "creator"             to "CT_SYNC",
            "create_dtime"        to now,
            "updater"             to ((row["EditorMemberID"] as? String) ?: "CT_SYNC"),
            "update_dtime"        to (transformer.epochMillisToLocalDateTime(row["EditTime"]) ?: now),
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
        val tstCd = row["TestCode"] as? String ?: return
        executor.delete(targetSchema, targetTable, pkColumns, mapOf("tst_cd" to tstCd))
    }

    private fun mapLargeCate(code: String): String = when (code) {
        "S00"  -> "TC_10"
        "S003","S004","S005","S032","S045","S054","S033","S055","S056",
        "S006","S007","S042","S008","S009","S034","S010","S011","S058" -> "TC_20"
        "S037","S018","S019","S041","S035","S039","S040","S046",
        "S020","S021","S022","S038","S023" -> "TC_30"
        "S025","S026","S027","S029","S059","S024" -> "TC_40"
        "S028","S043","S030","S031" -> "TC_50"
        "S052","S049","S048","S051","S044","S013","S014","S012",
        "S053","S015","S016","S050","S017","S057","S047" -> "TC_60"
        "S000","S036" -> "TC_70"
        "S001" -> "TC_80"
        else   -> "xxx"
    }

    private fun mapMethodCd(raw: String?): String? = when (raw) {
        "001"    -> "TM_001"
        "TM0001" -> "TM_002"
        "TM0002" -> "TM_003"
        "TM0003" -> "TM_004"
        "TM0004" -> "TM_005"
        "TM0005" -> "TM_006"
        "TM0006" -> "TM_007"
        "TM0007" -> "TM_008"
        "TM0008" -> "TM_009"
        "TM0009" -> "TM_010"
        "TM0010" -> "TM_011"
        "TM0011" -> "TM_012"
        "TM0012" -> "TM_013"
        "TM0013" -> "TM_014"
        "TM0014" -> "TM_015"
        "TM0015" -> "TM_016"
        "TM0016" -> "TM_017"
        "TM0017" -> "TM_018"
        "TM0018" -> "TM_019"
        "TM0019" -> "TM_020"
        "TM0020" -> "TM_021"
        "TM0021" -> "TM_022"
        "TM0023" -> "TM_023"
        "TW0022" -> "TM_024"
        "TW0024" -> "TM_025"
        else     -> raw
    }

    private fun mapDayweek(raw: String?): String? = when (raw) {
        "금"        -> "NNNNYNN"
        "수"        -> "NNYNNNN"
        "월, 목"    -> "YNNYNNN"
        "월, 수, 금" -> "YNYNYNN"
        "월,목"     -> "YNNYNNN"
        "월-금"     -> "YYYYYNN"
        "월-목"     -> "YYYYNNN"
        "일-월"     -> "YNNNNNY"
        "화"        -> "NYNNNNN"
        "화,금"     -> "NYNNYNN"
        else        -> raw
    }
}

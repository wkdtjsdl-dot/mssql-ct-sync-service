package com.idrsys.ailis.ctsync.application.sync.handler

import com.idrsys.ailis.ctsync.adapter.persistence.AtchFileRepository
import com.idrsys.ailis.ctsync.adapter.persistence.PgLookupRepository
import com.idrsys.ailis.ctsync.adapter.persistence.TstReportRepository

import com.idrsys.ailis.ctsync.application.sync.TableSyncHandler
import com.idrsys.ailis.ctsync.infrastructure.transform.CtTypeTransformer
import org.springframework.stereotype.Component
import java.time.LocalDateTime
import java.util.UUID

/**
 * LabRegFile (MSSQL) → tst_scm.tbs_tst_report + base_scm.csy_atch_file (PG)
 *
 * FileDisplayName 기준으로 두 가지 경로로 처리:
 *
 * [경로 A] TextReport / cTextReport
 *   → tbs_tst_report.rst_short (TextReport) 또는 rst_txt (cTextReport)
 *   → UNIQUE (tst_req_dt, tst_req_no, tst_cd) conflict 시 해당 필드만 COALESCE merge
 *
 * [경로 B] 이미지/PDF 등 나머지
 *   → csy_atch_file에 파일 메타 등록 (atch_file_id = LabRegFileID lowercase)
 *   → tbs_tst_report.atch_grup_id 세팅
 *     · 기존 atch_grup_id 있으면 재사용 (같은 그룹)
 *     · 없으면 신규 UUID 생성 → csy_atch_file + tbs_tst_report 동일 값 사용
 */
@Component
class LabRegFileSyncHandler(
    private val tstReportRepository: TstReportRepository,
    private val atchFileRepository: AtchFileRepository,
    private val lookup: PgLookupRepository,
    private val transformer: CtTypeTransformer
) : TableSyncHandler {

    override val mssqlTableName = "LabRegFile"
    override val mssqlPkColumns = listOf("LabRegFileID")
    override val targetSchema = "tst_scm"
    override val targetTable = "tbs_tst_report"
    override val pkColumns = listOf("tst_report_id")
    override val baselineTruncateTables = listOf(
        "tst_scm"  to "tbs_tst_report",
        "base_scm" to "csy_atch_file"
    )

    private val textReportDisplayNames = setOf("TextReport", "cTextReport")

    override suspend fun upsert(row: Map<String, Any?>) {
        val fileDisplayName = row["FileDisplayName"] as? String ?: return

        if (fileDisplayName in textReportDisplayNames) {
            handleTextReport(row, fileDisplayName)
        } else {
            handleAtchFile(row, fileDisplayName)
        }
    }

    override suspend fun delete(row: Map<String, Any?>) {
        val fileDisplayName = row["FileDisplayName"] as? String ?: return

        if (fileDisplayName in textReportDisplayNames) {
            val tstReqDt = transformer.toLocalDate(row["LabRegDate"]) ?: return
            val tstReqNo = (row["LabRegNo"] as? Number)?.toLong() ?: return
            val tstCd    = row["ReportCode"] as? String ?: return
            tstReportRepository.nullifyField(
                tstReqDt = tstReqDt,
                tstReqNo = tstReqNo,
                tstCd    = tstCd,
                isShort  = fileDisplayName == "TextReport",
                now      = LocalDateTime.now()
            )
        } else {
            val atchFileId = (row["LabRegFileID"] as? String)?.lowercase() ?: return
            atchFileRepository.delete(atchFileId)
            // tbs_tst_report.atch_grup_id는 유지 (같은 그룹의 다른 파일이 있을 수 있음)
        }
    }

    // -------------------------------------------------------------------------

    private suspend fun handleTextReport(row: Map<String, Any?>, fileDisplayName: String) {
        val tstReportId  = (row["LabRegFileID"] as? String)?.lowercase() ?: return
        val tstReqDt     = transformer.toLocalDate(row["LabRegDate"]) ?: return
        val tstReqNo     = (row["LabRegNo"] as? Number)?.toLong() ?: return
        val tstCd        = row["ReportCode"] as? String ?: return
        val textReport   = row["TextReport"] as? String
        val limsRcvDtime = transformer.epochMillisToLocalDateTime(row["FileStorageSaveTime"])
        val isShort      = fileDisplayName == "TextReport"

        tstReportRepository.upsert(
            tstReportId  = tstReportId,
            tstReqDt     = tstReqDt,
            tstReqNo     = tstReqNo,
            tstCd        = tstCd,
            rstShort     = if (isShort) textReport else null,
            rstTxt       = if (!isShort) textReport else null,
            limsRcvDtime = limsRcvDtime,
            now          = LocalDateTime.now()
        )
    }

    private suspend fun handleAtchFile(row: Map<String, Any?>, fileDisplayName: String) {
        val atchFileId = (row["LabRegFileID"] as? String)?.lowercase() ?: return
        val tstReqDt   = transformer.toLocalDate(row["LabRegDate"]) ?: return
        val tstReqNo   = (row["LabRegNo"] as? Number)?.toLong() ?: return
        val tstCd      = row["ReportCode"] as? String ?: return
        val fileNm     = row["FileStorageName"] as? String ?: return
        val filePath   = row["FileStoragePath"] as? String
        val fileExt    = row["FileExt"] as? String ?: ""
        val fileSize   = (row["FileSize"] as? Number)?.toInt() ?: 0

        val createDtime = transformer.epochMillisToLocalDateTime(row["FileCreateTime"])  // COALESCE(FileCreateTime, EditTime)
            ?: transformer.epochMillisToLocalDateTime(row["EditTime"])
        val editDtime  = transformer.epochMillisToLocalDateTime(row["EditTime"])
        val saveDtime  = transformer.epochMillisToLocalDateTime(row["FileStorageSaveTime"])
        val creator    = row["FileStorageSaveMemberID"] as? String
        val updater    = row["EditorMemberID"] as? String

        // atch_grup_id: 기존 그룹 재사용 or 신규 UUID
        val existingAtchGrupId = lookup.findAtchGrupId(tstReqDt, tstReqNo, tstCd)
        val atchGrupId = existingAtchGrupId ?: UUID.randomUUID().toString()

        val now = LocalDateTime.now()

        atchFileRepository.upsert(
            atchFileId   = atchFileId,
            atchGrupId   = atchGrupId,
            filePath     = filePath,
            fileNm       = fileNm,
            originFileNm = fileDisplayName,
            fileExt      = fileExt,
            fileSize     = fileSize,
            mimeTypeCd   = mimeTypeFromExt(fileExt),
            creator      = creator,
            createDtime  = createDtime,
            updater      = updater,
            updateDtime  = editDtime
        )

        // tbs_tst_report에 atch_grup_id 세팅 (없을 때만 실질적 write 발생)
        if (existingAtchGrupId == null) {
            tstReportRepository.upsertAtchGrupId(
                tstReportId  = atchFileId,
                tstReqDt     = tstReqDt,
                tstReqNo     = tstReqNo,
                tstCd        = tstCd,
                atchGrupId   = atchGrupId,
                limsRcvDtime = saveDtime,
                now          = now
            )
        }
    }

    private fun mimeTypeFromExt(ext: String): String = when (ext.lowercase()) {
        "pdf"        -> "application/pdf"
        "jpg","jpeg" -> "image/jpeg"
        "png"        -> "image/png"
        else         -> "application/octet-stream"
    }
}

package com.idrsys.ailis.ctsync.adapter.persistence

import io.r2dbc.spi.Parameters
import kotlinx.coroutines.reactor.awaitSingleOrNull
import org.springframework.beans.factory.annotation.Qualifier
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.stereotype.Component
import java.time.LocalDate
import java.time.LocalDateTime

@Component
class TstReportRepository(
    @Qualifier("PG_DB_CLIENT") private val databaseClient: DatabaseClient
) {

    /**
     * TextReport 또는 cTextReport 이벤트 하나를 upsert.
     *
     * UNIQUE KEY (tst_req_dt, tst_req_no, tst_cd) 기준으로 conflict 처리.
     * rst_short / rst_txt 중 null 로 넘긴 쪽은 기존 값을 유지 (COALESCE).
     *   - TextReport  이벤트: rstShort = 본문,  rstTxt = null
     *   - cTextReport 이벤트: rstShort = null,  rstTxt = 본문
     */
    suspend fun upsert(
        tstReportId: String,         // LabRegFileID (UUID string) — INSERT 시에만 사용, UPDATE 시 유지
        tstReqDt: LocalDate,
        tstReqNo: Long,
        tstCd: String,
        rstShort: String?,
        rstTxt: String?,
        limsRcvDtime: LocalDateTime?,
        now: LocalDateTime
    ) {
        databaseClient.sql(
            """
            INSERT INTO tst_scm.tbs_tst_report
              (tst_report_id, tst_req_dt, tst_req_no, tst_cd, rst_short, rst_txt, lims_rcv_dtime,
               delivery_yn, creator, create_dtime, updater, update_dtime)
            VALUES (:id, :dt, :no, :tst_cd, :rst_short, :rst_txt, :lims_rcv_dtime,
                    true, 'CT_SYNC', :now, 'CT_SYNC', :now)
            ON CONFLICT (tst_req_dt, tst_req_no, tst_cd) DO UPDATE SET
              rst_short      = COALESCE(EXCLUDED.rst_short,      tst_scm.tbs_tst_report.rst_short),
              rst_txt        = COALESCE(EXCLUDED.rst_txt,        tst_scm.tbs_tst_report.rst_txt),
              lims_rcv_dtime = GREATEST(EXCLUDED.lims_rcv_dtime, tst_scm.tbs_tst_report.lims_rcv_dtime),
              updater        = 'CT_SYNC',
              update_dtime   = :now
            """.trimIndent()
        )
            .bind("id", tstReportId)
            .bind("dt", tstReqDt)
            .bind("no", tstReqNo)
            .bind("tst_cd", tstCd)
            .bind("rst_short", rstShort ?: Parameters.`in`(String::class.java))
            .bind("rst_txt",   rstTxt   ?: Parameters.`in`(String::class.java))
            .bind("lims_rcv_dtime", limsRcvDtime ?: Parameters.`in`(LocalDateTime::class.java))
            .bind("now", now)
            .fetch()
            .rowsUpdated()
            .awaitSingleOrNull()
    }

    /**
     * 이미지/PDF 파일 이벤트: atch_grup_id만 세팅.
     * ON CONFLICT 시 atch_grup_id가 이미 있으면 유지 (COALESCE), 없으면 채움.
     */
    suspend fun upsertAtchGrupId(
        tstReportId: String,
        tstReqDt: LocalDate,
        tstReqNo: Long,
        tstCd: String,
        atchGrupId: String,
        limsRcvDtime: LocalDateTime?,
        now: LocalDateTime
    ) {
        databaseClient.sql(
            """
            INSERT INTO tst_scm.tbs_tst_report
              (tst_report_id, tst_req_dt, tst_req_no, tst_cd, atch_grup_id, lims_rcv_dtime,
               delivery_yn, creator, create_dtime, updater, update_dtime)
            VALUES (:id, :dt, :no, :tst_cd, :atch_grup_id, :lims_rcv_dtime,
                    true, 'CT_SYNC', :now, 'CT_SYNC', :now)
            ON CONFLICT (tst_req_dt, tst_req_no, tst_cd) DO UPDATE SET
              atch_grup_id   = COALESCE(tst_scm.tbs_tst_report.atch_grup_id, EXCLUDED.atch_grup_id),
              lims_rcv_dtime = GREATEST(EXCLUDED.lims_rcv_dtime, tst_scm.tbs_tst_report.lims_rcv_dtime),
              updater        = 'CT_SYNC',
              update_dtime   = :now
            """.trimIndent()
        )
            .bind("id", tstReportId)
            .bind("dt", tstReqDt)
            .bind("no", tstReqNo)
            .bind("tst_cd", tstCd)
            .bind("atch_grup_id", atchGrupId)
            .bind("lims_rcv_dtime", limsRcvDtime ?: Parameters.`in`(LocalDateTime::class.java))
            .bind("now", now)
            .fetch()
            .rowsUpdated()
            .awaitSingleOrNull()
    }

    /**
     * DELETE 이벤트: 해당 파일 종류에 대응하는 필드만 null 처리.
     * 행 자체를 삭제하지 않고 필드만 지움 (다른 종류 데이터는 보존).
     */
    suspend fun nullifyField(
        tstReqDt: LocalDate,
        tstReqNo: Long,
        tstCd: String,
        isShort: Boolean,   // true → rst_short, false → rst_txt
        now: LocalDateTime
    ) {
        val fieldCol = if (isShort) "rst_short" else "rst_txt"
        databaseClient.sql(
            """
            UPDATE tst_scm.tbs_tst_report
            SET "$fieldCol" = NULL,
                updater      = 'CT_SYNC',
                update_dtime = :now
            WHERE tst_req_dt = :dt AND tst_req_no = :no AND tst_cd = :tst_cd
            """.trimIndent()
        )
            .bind("now", now)
            .bind("dt", tstReqDt)
            .bind("no", tstReqNo)
            .bind("tst_cd", tstCd)
            .fetch()
            .rowsUpdated()
            .awaitSingleOrNull()
    }
}

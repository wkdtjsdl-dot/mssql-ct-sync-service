package com.idrsys.ailis.ctsync.adapter.persistence

import kotlinx.coroutines.reactor.awaitSingleOrNull
import org.springframework.beans.factory.annotation.Qualifier
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.stereotype.Component
import java.time.LocalDateTime

@Component
class GeneDataResultRepository(
    @Qualifier("PG_DB_CLIENT") private val databaseClient: DatabaseClient
) {

    /**
     * GeneDataRowID를 gene_tst_rst_id로 사용.
     * rst_data는 JSONB merge (||) — INSERT 시 생성, UPDATE 시 해당 key만 덮어씀.
     */
    suspend fun jsonbMergeUpsert(
        geneTstRstId: String,   // UUID string = GeneDataRowID
        tstReqDt: java.time.LocalDate,
        tstReqNo: Long,
        colCd: String,
        colVal: String?,
        now: LocalDateTime
    ) {
        val jsonFragment = if (colVal != null) {
            """{"$colCd": ${escapeJsonString(colVal)}}"""
        } else {
            """{"$colCd": null}"""
        }

        databaseClient.sql(
            """
            INSERT INTO tst_scm.gene_tst_rst (gene_tst_rst_id, tst_req_dt, tst_req_no, rst_data, creator, create_dtime, updater, update_dtime)
            VALUES (:id::uuid, :dt, :no, :json::jsonb, 'CT_SYNC', :now, 'CT_SYNC', :now)
            ON CONFLICT (gene_tst_rst_id) DO UPDATE
              SET rst_data     = tst_scm.gene_tst_rst.rst_data || EXCLUDED.rst_data,
                  updater      = 'CT_SYNC',
                  update_dtime = :now
            """.trimIndent()
        )
            .bind("id", geneTstRstId)
            .bind("dt", tstReqDt)
            .bind("no", tstReqNo)
            .bind("json", jsonFragment)
            .bind("now", now)
            .fetch()
            .rowsUpdated()
            .awaitSingleOrNull()
    }

    /**
     * DELETE 이벤트: rst_data에서 해당 col_cd key만 제거.
     */
    suspend fun removeJsonKey(geneTstRstId: String, colCd: String, now: LocalDateTime) {
        databaseClient.sql(
            """
            UPDATE tst_scm.gene_tst_rst
            SET rst_data     = rst_data - :colCd,
                updater      = 'CT_SYNC',
                update_dtime = :now
            WHERE gene_tst_rst_id = :id::uuid
            """.trimIndent()
        )
            .bind("colCd", colCd)
            .bind("now", now)
            .bind("id", geneTstRstId)
            .fetch()
            .rowsUpdated()
            .awaitSingleOrNull()
    }

    private fun escapeJsonString(value: String): String {
        val escaped = value
            .replace("\\", "\\\\")
            .replace("\"", "\\\"")
            .replace("\n", "\\n")
            .replace("\r", "\\r")
            .replace("\t", "\\t")
        return "\"$escaped\""
    }
}

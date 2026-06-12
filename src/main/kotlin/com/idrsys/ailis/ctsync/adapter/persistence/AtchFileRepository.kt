package com.idrsys.ailis.ctsync.adapter.persistence

import io.r2dbc.spi.Parameters
import kotlinx.coroutines.reactor.awaitSingleOrNull
import org.springframework.beans.factory.annotation.Qualifier
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.stereotype.Component
import java.time.LocalDateTime

@Component
class AtchFileRepository(
    @Qualifier("PG_DB_CLIENT") private val databaseClient: DatabaseClient
) {

    suspend fun upsert(
        atchFileId: String,
        atchGrupId: String,
        filePath: String?,
        fileNm: String,
        originFileNm: String,
        fileExt: String,
        fileSize: Int,
        mimeTypeCd: String,
        creator: String?,
        createDtime: LocalDateTime?,
        updater: String?,
        updateDtime: LocalDateTime?
    ) {
        val now = LocalDateTime.now()
        databaseClient.sql(
            """
            INSERT INTO base_scm.csy_atch_file
              (atch_file_id, atch_grup_id, file_type_cd, file_path, file_nm,
               origin_file_nm, file_ext, file_size, mime_type_cd, use_yn,
               creator, create_dtime, updater, update_dtime)
            VALUES (:id, :grup_id, 'RST_DOC', :file_path, :file_nm,
                    :origin_file_nm, :file_ext, :file_size, :mime_type_cd, true,
                    :creator, :create_dtime, :updater, :update_dtime)
            ON CONFLICT (atch_file_id) DO UPDATE SET
              atch_grup_id   = EXCLUDED.atch_grup_id,
              file_path      = EXCLUDED.file_path,
              file_nm        = EXCLUDED.file_nm,
              origin_file_nm = EXCLUDED.origin_file_nm,
              file_ext       = EXCLUDED.file_ext,
              file_size      = EXCLUDED.file_size,
              mime_type_cd   = EXCLUDED.mime_type_cd,
              updater        = EXCLUDED.updater,
              update_dtime   = EXCLUDED.update_dtime
            """.trimIndent()
        )
            .bind("id", atchFileId)
            .bind("grup_id", atchGrupId)
            .bind("file_path", filePath ?: Parameters.`in`(String::class.java))
            .bind("file_nm", fileNm)
            .bind("origin_file_nm", originFileNm)
            .bind("file_ext", fileExt)
            .bind("file_size", fileSize)
            .bind("mime_type_cd", mimeTypeCd)
            .bind("creator", creator ?: "CT_SYNC")
            .bind("create_dtime", createDtime ?: now)
            .bind("updater", updater ?: "CT_SYNC")
            .bind("update_dtime", updateDtime ?: now)
            .fetch()
            .rowsUpdated()
            .awaitSingleOrNull()
    }

    suspend fun delete(atchFileId: String) {
        databaseClient.sql("DELETE FROM base_scm.csy_atch_file WHERE atch_file_id = :id")
            .bind("id", atchFileId)
            .fetch()
            .rowsUpdated()
            .awaitSingleOrNull()
    }
}

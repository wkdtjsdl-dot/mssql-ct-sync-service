package com.idrsys.ailis.ctsync.adapter.persistence

import kotlinx.coroutines.reactor.awaitSingleOrNull
import org.springframework.beans.factory.annotation.Qualifier
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.stereotype.Component
import java.time.LocalDate
import java.util.Optional

data class PatientCodes(
    val tstReqPathCd: String?,
    val tstReqDivCd: String?,
    val tstReqStatCd: String?
)

@Component
class PgLookupRepository(
    @Qualifier("PG_DB_CLIENT") private val databaseClient: DatabaseClient
) {

    suspend fun findNextSpcmNo(tstReqDt: LocalDate, tstReqNo: Long): Int {
        return databaseClient.sql(
            """
            SELECT COALESCE(MAX(spcm_no), 0) + 1 AS next_no
            FROM tst_scm.rbs_spcm
            WHERE tst_req_dt = :dt AND tst_req_no = :no
            """.trimIndent()
        )
            .bind("dt", tstReqDt)
            .bind("no", tstReqNo)
            .map { row, _ -> row.get("next_no", Integer::class.java)?.toInt() ?: 1 }
            .one()
            .awaitSingleOrNull() ?: 1
    }

    suspend fun findColCd(tmplCd: String, colNm: String): String? {
        return databaseClient.sql(
            """
            SELECT col_cd FROM tst_scm.gene_tmpl_col
            WHERE tmpl_cd = :tmplCd AND col_nm = :colNm
            """.trimIndent()
        )
            .bind("tmplCd", tmplCd)
            .bind("colNm", colNm)
            .map { row, _ -> Optional.ofNullable(row.get("col_cd", String::class.java)) }
            .one()
            .awaitSingleOrNull()
            ?.orElse(null)
    }

    suspend fun findAtchGrupId(tstReqDt: LocalDate, tstReqNo: Long, tstCd: String): String? {
        return databaseClient.sql(
            """
            SELECT atch_grup_id FROM tst_scm.tbs_tst_report
            WHERE tst_req_dt = :dt AND tst_req_no = :no AND tst_cd = :tst_cd
            """.trimIndent()
        )
            .bind("dt", tstReqDt)
            .bind("no", tstReqNo)
            .bind("tst_cd", tstCd)
            .map { row, _ -> Optional.ofNullable(row.get("atch_grup_id", String::class.java)) }
            .one()
            .awaitSingleOrNull()
            ?.orElse(null)
    }

    /**
     * ProgCompCode.CompGroupCode → base_scm.cco_dept 조인하여 branch_cd(up_dept_cd), bzoffi_cd(dept_cd) 조회.
     * 100번 정도관리 부서 제외: dept_cd NOT IN ('99100100','99200100','99300100')
     * CompGroupCode가 blank이면 Pair(null, null) 반환.
     */
    suspend fun findBranchAndBzoffi(compGroupCode: String): Pair<String?, String?> =
        findBranchAndBzoffiInternal(compGroupCode, excludeQc = true)

    /**
     * progcompsubcode.CompGroupCode → base_scm.cco_dept 조인.
     * 정도관리 부서 제외 없음 (sub 프로시저 기준).
     */
    suspend fun findBranchAndBzoffiAll(compGroupCode: String): Pair<String?, String?> =
        findBranchAndBzoffiInternal(compGroupCode, excludeQc = false)

    private suspend fun findBranchAndBzoffiInternal(compGroupCode: String, excludeQc: Boolean): Pair<String?, String?> {
        if (compGroupCode.isBlank()) return Pair(null, null)
        val qcFilter = if (excludeQc) "AND dept_cd NOT IN ('99100100','99200100','99300100')" else ""
        return databaseClient.sql(
            """
            SELECT up_dept_cd, dept_cd
            FROM base_scm.cco_dept
            WHERE bzoffi_cd = :compGroupCode
              $qcFilter
            LIMIT 1
            """.trimIndent()
        )
            .bind("compGroupCode", compGroupCode)
            .map { row, _ ->
                Pair(
                    row.get("up_dept_cd", String::class.java),
                    row.get("dept_cd", String::class.java)
                )
            }
            .one()
            .awaitSingleOrNull() ?: Pair(null, null)
    }

    suspend fun hasSubItems(tstCd: String): Boolean {
        return databaseClient.sql(
            """
            SELECT EXISTS (
                SELECT 1 FROM tst_scm.bts_item_sub
                WHERE tst_cd = :tstCd
            )
            """.trimIndent()
        )
            .bind("tstCd", tstCd)
            .map { row, _ -> row.get(0, Boolean::class.java) ?: false }
            .one()
            .awaitSingleOrNull() ?: false
    }

    suspend fun findCustMstId(custCd: String): String? {
        return databaseClient.sql(
            """
            SELECT cust_mst_id FROM sales_scm.scs_cust_mst
            WHERE cust_cd = :custCd
            """.trimIndent()
        )
            .bind("custCd", custCd)
            .map { row, _ -> row.get("cust_mst_id", String::class.java) }
            .one()
            .awaitSingleOrNull()
    }

    suspend fun findTstNm(tstCd: String): String? {
        return databaseClient.sql(
            """
            SELECT tst_nm FROM tst_scm.bts_item
            WHERE tst_cd = :tstCd
            """.trimIndent()
        )
            .bind("tstCd", tstCd)
            .map { row, _ -> row.get("tst_nm", String::class.java) }
            .one()
            .awaitSingleOrNull()
    }

    suspend fun findPatientCodes(tstReqDt: LocalDate, tstReqNo: Long): PatientCodes? {
        return databaseClient.sql(
            """
            SELECT tst_req_path_cd, tst_req_div_cd, tst_req_stat_cd
            FROM tst_scm.rbs_patient
            WHERE tst_req_dt = :dt AND tst_req_no = :no
            """.trimIndent()
        )
            .bind("dt", tstReqDt)
            .bind("no", tstReqNo)
            .map { row, _ ->
                PatientCodes(
                    tstReqPathCd = row.get("tst_req_path_cd", String::class.java),
                    tstReqDivCd  = row.get("tst_req_div_cd", String::class.java),
                    tstReqStatCd = row.get("tst_req_stat_cd", String::class.java)
                )
            }
            .one()
            .awaitSingleOrNull()
    }
}

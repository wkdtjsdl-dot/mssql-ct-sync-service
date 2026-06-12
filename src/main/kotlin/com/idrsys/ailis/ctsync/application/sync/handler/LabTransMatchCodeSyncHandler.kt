package com.idrsys.ailis.ctsync.application.sync.handler

import com.idrsys.ailis.ctsync.adapter.persistence.PgLookupRepository
import com.idrsys.ailis.ctsync.adapter.persistence.PgUpsertExecutor

import com.idrsys.ailis.ctsync.application.sync.TableSyncHandler
import com.idrsys.ailis.ctsync.infrastructure.transform.CtTypeTransformer
import org.springframework.stereotype.Component
import java.time.LocalDateTime

/**
 * LabTransMatchCode (MSSQL) → sales_scm.scs_cust_tst_cd_mpg (PG)
 *
 * MSSQL PK: (CompCode, CompMatchCode, CompMatchSubCode)
 * PG PK: cust_tst_cd_mpg_id (= MatchCodeID)
 *
 * cust_mst_id: scs_cust_mst WHERE cust_cd = CompCode lookup
 * tst_nm: bts_item WHERE tst_cd = CenterMatchCode lookup
 * updater: COALESCE(EditormemberID, RegistMemberID)
 */
@Component
class LabTransMatchCodeSyncHandler(
    private val executor: PgUpsertExecutor,
    private val lookup: PgLookupRepository,
    private val transformer: CtTypeTransformer
) : TableSyncHandler {

    override val mssqlTableName = "LabTransMatchCode"
    override val mssqlPkColumns = listOf("CompCode", "CompMatchCode", "CompMatchSubCode")
    override val targetSchema = "sales_scm"
    override val targetTable = "scs_cust_tst_cd_mpg"
    override val pkColumns = listOf("cust_tst_cd_mpg_id")
    

    override suspend fun upsert(row: Map<String, Any?>) {
        val custTstCdMpgId = (row["MatchCodeID"] as? String)?.lowercase() ?: return
        val custCd         = row["CompCode"] as? String ?: return
        val tstCd          = row["CenterMatchCode"] as? String

        val custMstId = lookup.findCustMstId(custCd)
        val tstNm     = tstCd?.let { lookup.findTstNm(it) }
        val now       = LocalDateTime.now()

        val mapped = mapOf(
            "cust_tst_cd_mpg_id" to custTstCdMpgId,
            "cust_mst_id"        to custMstId,
            "cust_cd"            to custCd,
            "cust_tst_cd"        to (row["CompMatchCode"] as? String ?: return),
            "cust_sub_tst_cd"    to (row["CompMatchSubCode"] as? String),
            "cust_tst_nm"        to row["CompMatchName"],
            "tst_cd"             to tstCd,
            "tst_nm"             to tstNm,
            "creator"            to (row["RegistMemberID"] as? String ?: "CT_SYNC"),
            "create_dtime"       to (transformer.epochMillisToLocalDateTime(row["RegistTime"]) ?: now),
            "updater"            to (row["EditormemberID"] as? String
                                    ?: row["RegistMemberID"] as? String
                                    ?: "CT_SYNC"),
            "update_dtime"       to (transformer.epochMillisToLocalDateTime(row["EditTime"]) ?: now),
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
        val custTstCdMpgId = (row["MatchCodeID"] as? String)?.lowercase() ?: return
        executor.delete(
            targetSchema, targetTable, pkColumns,
            mapOf("cust_tst_cd_mpg_id" to custTstCdMpgId)
        )
    }
}

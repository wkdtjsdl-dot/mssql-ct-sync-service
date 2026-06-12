package com.idrsys.ailis.ctsync.application.sync.handler

import com.idrsys.ailis.ctsync.adapter.persistence.PgUpsertExecutor

import com.idrsys.ailis.ctsync.application.sync.TableSyncHandler
import com.idrsys.ailis.ctsync.infrastructure.transform.CtTypeTransformer
import org.springframework.stereotype.Component
import java.time.LocalDateTime

/**
 * LabOrderPrice (MSSQL) → tst_scm.bts_stnd_charge (PG)
 *
 * MSSQL PK: (OrderCode, OrderPriceBeginDate, OrderPriceEndDate)
 * PG UNIQUE: (tst_cd, apply_start_dt) — EndDate는 conflict key 미포함
 *
 * PG 스키마에 updater/update_dtime 없음 → ON CONFLICT 시 가격 데이터만 갱신
 * stnd_charge_id = OrderPriceID — INSERT 시에만 사용, UPDATE 시 유지
 * OrderSupplyPrice nullable → null이면 0.0
 */
@Component
class LabOrderPriceSyncHandler(
    private val executor: PgUpsertExecutor,
    private val transformer: CtTypeTransformer
) : TableSyncHandler {

    override val mssqlTableName = "LabOrderPrice"
    override val mssqlPkColumns = listOf("OrderCode", "OrderPriceBeginDate", "OrderPriceEndDate")
    override val targetSchema = "tst_scm"
    override val targetTable = "bts_stnd_charge"
    override val pkColumns = listOf("tst_cd", "apply_start_dt")
    

    override suspend fun upsert(row: Map<String, Any?>) {
        val tstCd        = row["OrderCode"] as? String ?: return
        val applyStartDt = transformer.toLocalDate(row["OrderPriceBeginDate"]) ?: return
        val applyEndDt   = transformer.toLocalDate(row["OrderPriceEndDate"]) ?: return

        val mapped = mapOf(
            "stnd_charge_id"          to (row["OrderPriceID"] as? String),
            "tst_cd"                  to tstCd,
            "apply_start_dt"          to applyStartDt,
            "apply_end_dt"            to applyEndDt,
            "insu_cd"                 to row["InsureCode"],
            "insu_cate_no"            to row["InsureClassNo"],
            "relat_value_point"       to transformer.toDouble(row["InsurePoint"]),
            "insure_price"            to (transformer.toDouble(row["InsurePrice"]) ?: 0.0),
            "qlad_charge"             to (transformer.toDouble(row["AdditivePrice"]) ?: 0.0),
            "stnd_price"              to (transformer.toDouble(row["OrderDefaultPrice"]) ?: 0.0),
            "lowest_charge"           to (transformer.toDouble(row["OrderLimitPrice"]) ?: 0.0),
            "qlad_cd"                 to row["AdditiveCode"],
            "relat_value_qlad_point"  to (transformer.toDouble(row["AdditivePoint"]) ?: 0.0),
            "output_insu_cd"          to row["InsurePrintCode"],
            "total_qlad_charge"       to (transformer.toDouble(row["OrderAdditivePrice"]) ?: 0.0),
            "supval"                  to (transformer.toDouble(row["OrderSupplyPrice"]) ?: 0.0),
            "addtax"                  to (transformer.toDouble(row["OrderAdditionalTax"]) ?: 0.0),
            "creator"                 to "CT_SYNC",
            "create_dtime"            to LocalDateTime.now(),
        )
        executor.upsert(
            schema               = targetSchema,
            table                = targetTable,
            pkColumns            = pkColumns,
            row                  = mapped,
            updateExcludeColumns = setOf("stnd_charge_id", "creator", "create_dtime")
        )
    }

    override suspend fun delete(row: Map<String, Any?>) {
        val tstCd        = row["OrderCode"] as? String ?: return
        val applyStartDt = transformer.toLocalDate(row["OrderPriceBeginDate"]) ?: return

        executor.delete(
            targetSchema, targetTable, pkColumns,
            mapOf("tst_cd" to tstCd, "apply_start_dt" to applyStartDt)
        )
    }
}

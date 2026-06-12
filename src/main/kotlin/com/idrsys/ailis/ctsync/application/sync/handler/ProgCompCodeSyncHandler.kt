package com.idrsys.ailis.ctsync.application.sync.handler

import com.idrsys.ailis.ctsync.adapter.persistence.PgLookupRepository
import com.idrsys.ailis.ctsync.adapter.persistence.PgUpsertExecutor

import com.idrsys.ailis.ctsync.application.sync.TableSyncHandler
import com.idrsys.ailis.ctsync.infrastructure.transform.CtTypeTransformer
import org.springframework.stereotype.Component
import java.time.LocalDateTime
import java.util.Base64
import java.util.UUID

/**
 * ProgCompCode (MSSQL) → sales_scm.scs_cust_mst (PG)
 *
 * MSSQL PK: CompCode
 * PG UNIQUE: cust_cd (scs_cust_mst_unique)
 *
 * 전략: PRE_LAUNCH 시작 전 TRUNCATE scs_cust_mst → CDC upsert
 *   - extn_auth_key: 외부 전달키, TRUNCATE 전 백업 후 UPDATE로 복원
 *     INSERT 시 UUID→base64 생성, UPDATE 시 변경 금지 (updateExcludeColumns)
 *   - branch_cd / bzoffi_cd: CompGroupCode → base_scm.cco_dept lookup
 *   - frgn_acct_yn: CompGroupCode in ('721','722','723','724','725')
 *   - cust_stat_cd: IsCompUseCode true → 'CSST_N', false → 'CSST_TS'
 *   - bill_pic_emai_addr: PG 스키마 컬럼명 오타 (email → emai)
 *   - gcc_stmt_method_cd: 'CSMT_AT' 고정
 */
@Component
class ProgCompCodeSyncHandler(
    private val executor: PgUpsertExecutor,
    private val lookup: PgLookupRepository,
    private val transformer: CtTypeTransformer
) : TableSyncHandler {

    override val mssqlTableName = "ProgCompCode"
    override val mssqlPkColumns = listOf("CompCode")
    override val targetSchema = "sales_scm"
    override val targetTable = "scs_cust_mst"
    override val pkColumns = listOf("cust_cd")
    

    private val frgnGroupCodes = setOf("721", "722", "723", "724", "725")

    override suspend fun upsert(row: Map<String, Any?>) {
        val custMstId = (row["CompCodeID"] as? String)?.lowercase() ?: return
        val custCd    = row["CompCode"] as? String ?: return
        val compGroupCode = row["CompGroupCode"] as? String ?: ""
        val isFrgn    = compGroupCode in frgnGroupCodes
        val isUse     = (row["IsCompUseCode"] as? Boolean) == true

        val (branchCd, bzoffiCd) = lookup.findBranchAndBzoffi(compGroupCode)
        val now = LocalDateTime.now()

        val mapped = mapOf(
            "cust_mst_id"                  to custMstId,
            "cust_cd"                      to custCd,
            "cust_nm"                      to (row["CompName"] as? String ?: return),
            "rst_output_cust_nm"           to row["CompPrintName"],
            "rprs_nm"                      to row["CompBizPresident"],
            "rprs_cust_yn"                 to true,
            "rprs_cust_cd"                 to custCd,
            "cust_div_cd"                  to "CSDV_DA",
            "direct_acct_cd"               to custCd,
            "direct_acct_acct_cd"          to null,
            "frgn_acct_yn"                 to isFrgn,
            "study_proj_cust_yn"           to false,
            "study_proj_nm"                to null,
            "natn_cd"                      to (if (isFrgn) "" else "UN_KR"),
            "use_lang_cd"                  to (if (isFrgn) "" else "LG_KO"),
            "crcy_cd"                      to (if (isFrgn) "" else "CRCY_KRW"),
            "cust_stat_cd"                 to (if (isUse) "CSST_N" else "CSST_TS"),
            "req_poss_yn"                  to isUse,
            "cust_type_cd"                 to "CSTP_H",
            "cust_grade_cd"                to null,
            "branch_cd"                    to branchCd,
            "bzoffi_cd"                    to bzoffiCd,
            "bzoffi_pic_id"                to null,
            "asrt_cd"                      to null,
            "zipcd"                        to null,
            "addr1"                        to null,
            "addr2"                        to null,
            "hp_url"                       to null,
            "care_inst_no"                 to null,
            "care_inst_id"                 to null,
            "bizrno"                       to (row["CompBizNo"] as? String)?.replace("-", ""),
            "corp_no"                      to null,
            "bzse"                         to row["CompBizUpjong"],
            "bztp"                         to row["CompBizUptea"],
            "biznm"                        to row["CompBizName"],
            "bizreg_rprs_nm"               to row["CompBizPresident"],
            "open_dt"                      to transformer.toLocalDate(row["CompBizBeginDate"]),
            "bill_publ_yn"                 to !isFrgn,
            "bill_auto_publ_target_yn"     to !isFrgn,
            "addtax_incl_yn"               to !isFrgn,
            "tax_div_cd"                   to (if (isFrgn) "TXDV_TE" else "TXDV_T"),
            "bill_pic"                     to null,
            "bill_pic_emai_addr"           to row["CompEmail"],
            "bill_pic_telno"               to row["CompPhoneNo"],
            "bill_publ_dt"                 to 31,
            "rprs_acct_bill_comb_publ_yn"  to false,
            "pay_rtday"                    to 30,
            "pay_plan_dt"                  to 31,
            "pay_method_cd"                to null,
            "gcc_stmt_method_cd"           to "CSMT_AT",
            "sap_cust_cd"                  to row["CompFinancialCode"],
            "spcm_pickup_method_cd"        to "SPUM_PUCE",
            "gcg_pickup_pic_emp_no"        to null,
            "trunc_unit_cd"                to "TCUT_C_0",
            "invc_email_recp_yn"           to false,
            "invc_recp_email_addr"         to null,
            "outamt_writing_yn"            to true,
            "sot_output_yn"                to !isFrgn,
            "sot_output_qnty"              to 1,
            "rst_ntcn_recp_yn"             to false,
            "rst_ntcn_recp_email_addr"     to null,
            "req_method_cd"                to "RQMT_RQIF",
            "req_if_type_cd"               to "RITP_HPEX",
            "req_div_cd"                   to "RQDV_NR",
            "tel_no"                       to row["CompPhoneNo"],
            "fax_no"                       to row["CompFaxNo"],
            "atch_file_grup_id"            to null,
            "req_poss_tst_limit_yn"        to false,
            "extn_auth_key"                to generateExtnAuthKey(),
            "gc_acct_pic_id"               to null,
            "gc_acct_pic_nm"               to null,
            "gc_acct_pic_telno"            to null,
            "creator"                      to ((row["RegistMemberID"] as? String) ?: "CT_SYNC"),
            "create_dtime"                 to (transformer.epochMillisToLocalDateTime(row["RegistTime"]) ?: now),
            "updater"                      to ((row["EditorMemberID"] as? String) ?: "CT_SYNC"),
            "update_dtime"                 to (transformer.epochMillisToLocalDateTime(row["EditTime"]) ?: now),
        )
        executor.upsert(
            schema               = targetSchema,
            table                = targetTable,
            pkColumns            = pkColumns,
            row                  = mapped,
            updateExcludeColumns = setOf("cust_mst_id", "extn_auth_key", "creator", "create_dtime")
        )
    }

    override suspend fun delete(row: Map<String, Any?>) {
        val custCd = row["CompCode"] as? String ?: return
        executor.delete(
            targetSchema, targetTable, pkColumns,
            mapOf("cust_cd" to custCd)
        )
    }

    private fun generateExtnAuthKey(): String =
        Base64.getEncoder().encodeToString(
            UUID.randomUUID().toString().uppercase().toByteArray()
        )
}

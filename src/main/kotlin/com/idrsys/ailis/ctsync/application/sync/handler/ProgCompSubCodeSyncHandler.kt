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
 * progcompsubcode (MSSQL) → sales_scm.scs_cust_mst (PG)
 *
 * MSSQL PK: (CompCode, CompSubCode)
 * PG UNIQUE: cust_cd = CompSubCode (scs_cust_mst_unique)
 *
 * ProgCompCode(CSDV_DA)와 동일 테이블에 INSERT — cust_div_cd = 'CSDV_RA' (재수탁거래처)
 *
 * cust_mst_id: 마이그 시 hash table 사용했으나 CDC에서는 불필요 → UUID 신규생성 (INSERT only, updateExclude)
 * direct_acct_cd = CompCode (부모 거래처 코드)
 * branch/bzoffi: cco_dept lookup, NOT IN 제외 없음 (sub 프로시저 기준)
 * bizrno: replace('-','') 후 length=10인 경우만 세팅
 * 스킵: CompSubCode = 'L0'
 * creator/create_dtime = EditorMemberID/EditTime (RegistTime 필드 없음)
 */
@Component
class ProgCompSubCodeSyncHandler(
    private val executor: PgUpsertExecutor,
    private val lookup: PgLookupRepository,
    private val transformer: CtTypeTransformer
) : TableSyncHandler {

    override val mssqlTableName = "ProgCompSubCode"
    override val mssqlPkColumns = listOf("CompCode", "CompSubCode")
    override val targetSchema = "sales_scm"
    override val targetTable = "scs_cust_mst"
    override val pkColumns = listOf("cust_cd")
    // ProgCompCode와 동일 테이블(scs_cust_mst) 공유.
    // 베이스라인 시 TRUNCATE는 ProgCompCode에서 담당 → SubCode는 스킵 (ProgCompCode → ProgCompSubCode 순서로 실행)
    override val baselineTruncateTables: List<Pair<String, String>> = emptyList()


    private val frgnGroupCodes = setOf("721", "722", "723", "724", "725")

    override suspend fun upsert(row: Map<String, Any?>) {
        val custCd = row["CompSubCode"] as? String ?: return
        if (custCd == "L0") return

        val compCode      = row["CompCode"] as? String ?: return
        val compGroupCode = row["CompGroupCode"] as? String ?: ""
        val isFrgn        = compGroupCode in frgnGroupCodes
        val isUse         = (row["IsCompUseSubCode"] as? Boolean) == true

        val (branchCd, bzoffiCd) = lookup.findBranchAndBzoffiAll(compGroupCode)
        val now = LocalDateTime.now()

        val editorId  = row["EditorMemberID"] as? String ?: "CT_SYNC"
        val editDtime = transformer.epochMillisToLocalDateTime(row["EditTime"]) ?: now

        val rawBizNo = (row["CompSubBizNo"] as? String)?.replace("-", "")
        val bizrno   = if (rawBizNo?.length == 10) rawBizNo else null

        val mapped = mapOf(
            "cust_mst_id"                  to UUID.randomUUID().toString(),
            "cust_cd"                      to custCd,
            "cust_nm"                      to (row["CompSubName"] as? String ?: return),
            "rst_output_cust_nm"           to row["CompSubName"],
            "rprs_nm"                      to null,
            "rprs_cust_yn"                 to true,
            "rprs_cust_cd"                 to null,
            "cust_div_cd"                  to "CSDV_RA",
            "direct_acct_cd"               to compCode,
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
            "zipcd"                        to row["CompSubZipCode"],
            "addr1"                        to row["CompSubAddress01"],
            "addr2"                        to row["CompSubAddress02"],
            "hp_url"                       to row["CompSubHomePage"],
            "care_inst_no"                 to null,
            "care_inst_id"                 to null,
            "bizrno"                       to bizrno,
            "corp_no"                      to null,
            "bzse"                         to row["CompSubBizUpjong"],
            "bztp"                         to row["CompSubBizUptea"],
            "biznm"                        to row["CompSubBizName"],
            "bizreg_rprs_nm"               to row["CompSubBizPresident"],
            "open_dt"                      to transformer.toLocalDate(row["CompSubBeginDate"]),
            "bill_publ_yn"                 to false,
            "bill_auto_publ_target_yn"     to false,
            "addtax_incl_yn"               to false,
            "tax_div_cd"                   to "TXDV_TE",
            "bill_pic"                     to null,
            "bill_pic_emai_addr"           to null,
            "bill_pic_telno"               to row["CompSubPhoneNo"],
            "bill_publ_dt"                 to null,
            "rprs_acct_bill_comb_publ_yn"  to false,
            "pay_rtday"                    to null,
            "pay_plan_dt"                  to null,
            "pay_method_cd"                to null,
            "gcc_stmt_method_cd"           to "CSMT_AT",
            "sap_cust_cd"                  to null,
            "spcm_pickup_method_cd"        to "SPUM_PUCE",
            "gcg_pickup_pic_emp_no"        to null,
            "trunc_unit_cd"                to null,
            "invc_email_recp_yn"           to false,
            "invc_recp_email_addr"         to null,
            "outamt_writing_yn"            to false,
            "sot_output_yn"                to false,
            "sot_output_qnty"              to 0,
            "rst_ntcn_recp_yn"             to false,
            "rst_ntcn_recp_email_addr"     to null,
            "req_method_cd"                to null,
            "req_if_type_cd"               to null,
            "req_div_cd"                   to "RQDV_NR",
            "tel_no"                       to row["CompSubPhoneNo"],
            "fax_no"                       to row["CompSubFaxNo"],
            "atch_file_grup_id"            to null,
            "req_poss_tst_limit_yn"        to false,
            "extn_auth_key"                to generateExtnAuthKey(),
            "gc_acct_pic_id"               to null,
            "gc_acct_pic_nm"               to row["CompSubManagerName"],
            "gc_acct_pic_telno"            to row["CompSubManagerPhoneNo"],
            "creator"                      to editorId,
            "create_dtime"                 to editDtime,
            "updater"                      to editorId,
            "update_dtime"                 to editDtime,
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
        val custCd = row["CompSubCode"] as? String ?: return
        if (custCd == "L0") return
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

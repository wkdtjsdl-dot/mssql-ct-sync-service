package com.idrsys.ailis.ctsync.application.sync

interface TableSyncHandler {
    val mssqlTableName: String           // MSSQL 원본 테이블명 (ct_sync_control.table_name 과 일치)
    val mssqlPkColumns: List<String>     // MSSQL 테이블 실제 PK 컬럼명 (CHANGETABLE JOIN 조건 생성용)
    val targetSchema: String             // PG 타겟 스키마
    val targetTable: String              // PG 타겟 테이블 (주 대상)
    val pkColumns: List<String>          // PG PK 컬럼명

    /**
     * 베이스라인 TRUNCATE 대상 테이블 목록.
     * 기본값: [(targetSchema, targetTable)]
     * LabRegFileSyncHandler 등 멀티 타겟 핸들러는 override.
     */
    val baselineTruncateTables: List<Pair<String, String>>
        get() = listOf(targetSchema to targetTable)

    suspend fun upsert(row: Map<String, Any?>)
    suspend fun delete(row: Map<String, Any?>)
}

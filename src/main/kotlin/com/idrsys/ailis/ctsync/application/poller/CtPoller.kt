package com.idrsys.ailis.ctsync.application.poller

import com.idrsys.ailis.ctsync.adapter.persistence.CtSyncControl
import com.idrsys.ailis.ctsync.adapter.persistence.CtSyncControlRepository
import com.idrsys.ailis.ctsync.application.sync.TableSyncRegistry
import com.idrsys.ailis.ctsync.infrastructure.transform.toRow
import java.sql.ResultSet
import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import org.springframework.beans.factory.annotation.Qualifier
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component

/**
 * MSSQL Change Tracking 폴러.
 *
 * 동작 흐름 (fixedDelay → 이전 사이클 완료 후 대기, 겹침 없음):
 *   1. CHANGE_TRACKING_CURRENT_VERSION() 캡처
 *   2. enabled=true 테이블 순회
 *   3. 가드 체크: lastSyncVersion < minValidVersion → 에러 마킹 + disable
 *   4. CHANGETABLE(CHANGES ..., @last) LEFT JOIN 원본 테이블
 *   5. 변경분 없으면 watermark만 갱신
 *   6. 변경분 있으면 CtApplyService.applyInTransaction (PG 트랜잭션 내 핸들러 팬아웃 + watermark)
 *   7. 예외 → last_error 마킹, 다음 사이클 재시도
 *
 * CHANGETABLE SELECT 설계:
 *   - ct.[PK] AS [__pk_PK] : CT 테이블의 PK (D 포함 모든 오퍼레이션에서 유효)
 *   - t.*                   : 원본 테이블 모든 컬럼 (D이면 NULL)
 *   - 코드에서 row[pk] = row[__pk_pk] 로 덮어써 D 케이스 안전 처리
 */
@Component
class CtPoller(
    private val registry: TableSyncRegistry,
    private val controlRepo: CtSyncControlRepository,
    private val applyService: CtApplyService,
    @Qualifier("MSSQL_JDBC") private val mssqlJdbc: JdbcTemplate,
) {
    private val log = KotlinLogging.logger {}

    @Scheduled(fixedDelayString = "\${sync.polling-interval-ms:30000}")
    fun poll() = runBlocking {
        val currentVersion = withContext(Dispatchers.IO) {
            runCatching {
                mssqlJdbc.queryForObject("SELECT CHANGE_TRACKING_CURRENT_VERSION()", Long::class.java)
            }.getOrNull()
        }
        if (currentVersion == null) {
            log.warn { "CHANGE_TRACKING_CURRENT_VERSION() returned null — MSSQL CT 비활성화 상태?" }
            return@runBlocking
        }

        val enabledTables = controlRepo.findAllEnabled()
        if (enabledTables.isEmpty()) return@runBlocking

        for (ctrl in enabledTables) {
            try {
                pollTable(ctrl, currentVersion)
            } catch (e: Exception) {
                log.error(e) { "[${ctrl.tableName}] 폴 사이클 예외 — 다음 사이클 재시도" }
                runCatching { controlRepo.markError(ctrl.tableName, e.message?.take(500)) }
            }
        }
    }

    private suspend fun pollTable(ctrl: CtSyncControl, currentVersion: Long) {
        val lastVersion = ctrl.lastSyncVersion
        if (lastVersion == null) {
            controlRepo.markError(ctrl.tableName, "lastSyncVersion null — 베이스라인 필요")
            return
        }

        // 가드: CT retention 체크
        val minValid = withContext(Dispatchers.IO) {
            runCatching {
                mssqlJdbc.queryForObject(
                    "SELECT CHANGE_TRACKING_MIN_VALID_VERSION(OBJECT_ID(?))",
                    Long::class.java, ctrl.tableName
                )
            }.getOrNull()
        }
        if (minValid != null && lastVersion < minValid) {
            log.error { "[${ctrl.tableName}] Re-baseline 필요: lastSyncVersion=$lastVersion < minValidVersion=$minValid" }
            controlRepo.disable(ctrl.tableName)
            controlRepo.markError(ctrl.tableName, "Re-baseline required: lastSyncVersion=$lastVersion < minValidVersion=$minValid")
            return
        }

        val handlers = registry.find(ctrl.tableName)
        if (handlers.isNullOrEmpty()) {
            log.warn { "[${ctrl.tableName}] 등록된 핸들러 없음 — 스킵" }
            return
        }
        val pkCols = handlers.first().mssqlPkColumns

        // MSSQL CHANGETABLE 조회
        val changes = withContext(Dispatchers.IO) {
            fetchChanges(ctrl.tableName, pkCols, lastVersion)
        }

        if (changes.isEmpty()) {
            controlRepo.updateLastSync(ctrl.tableName, currentVersion)
            return
        }

        // PG 트랜잭션 내 핸들러 팬아웃 + watermark 갱신
        applyService.applyInTransaction(handlers, changes, ctrl.tableName, currentVersion)
        controlRepo.clearError(ctrl.tableName)

        log.debug { "[${ctrl.tableName}] 적용 완료: ${changes.size}건, version $lastVersion → $currentVersion" }
    }

    private fun fetchChanges(
        tableName: String,
        pkCols: List<String>,
        lastVersion: Long
    ): List<Map<String, Any?>> {
        // ct.[PK] AS [__pk_PK] : D 오퍼레이션에서도 PK 확보
        val pkAliasSql = pkCols.joinToString(", ") { "ct.[$it] AS [__pk_$it]" }
        val joinCond   = pkCols.joinToString(" AND ") { "ct.[$it] = t.[$it]" }

        val sql = """
            SELECT ct.SYS_CHANGE_OPERATION, $pkAliasSql, t.*
            FROM CHANGETABLE(CHANGES dbo.[$tableName], ?) ct
            LEFT JOIN dbo.[$tableName] t ON $joinCond
        """.trimIndent()

        return mssqlJdbc.query(sql, { rs: ResultSet, _ ->
            val row = rs.toRow().toMutableMap()
            // D 케이스: t.* 모두 NULL이지만 __pk_xxx 에서 PK 확보
            pkCols.forEach { pk -> row[pk] = row["__pk_$pk"] ?: row[pk] }
            row
        }, lastVersion)
    }
}

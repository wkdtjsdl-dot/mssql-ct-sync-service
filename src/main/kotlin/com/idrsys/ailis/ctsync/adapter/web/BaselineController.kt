package com.idrsys.ailis.ctsync.adapter.web

import com.idrsys.ailis.ctsync.application.baseline.BaselineService
import com.idrsys.ailis.ctsync.adapter.persistence.CtSyncControlRepository
import io.github.oshai.kotlinlogging.KotlinLogging
import org.springframework.beans.factory.annotation.Value
import org.springframework.http.HttpStatus
import org.springframework.web.bind.annotation.*
import org.springframework.web.server.ResponseStatusException

/**
 * 베이스라인 관리 어드민 API.
 *
 * POST /admin/baseline/{tableName}
 *   Authorization: Bearer <ADMIN_TOKEN>
 *   → 200 { "tableName": "...", "rows": 1234 }
 *   → 409 베이스라인 이미 진행 중
 *   → 401 토큰 불일치
 *   → 404 테이블 없음 (핸들러 미등록)
 *
 * GET /admin/baseline/status
 *   Authorization: Bearer <ADMIN_TOKEN>
 *   → 현재 실행 중인 테이블 목록
 *
 * GET /admin/sync/status
 *   Authorization: Bearer <ADMIN_TOKEN>
 *   → ct_sync_control 전체 조회
 */
@RestController
@RequestMapping("/admin")
class BaselineController(
    private val baselineService: BaselineService,
    private val controlRepo: CtSyncControlRepository,
    @Value("\${admin.token}") private val adminToken: String,
) {
    private val log = KotlinLogging.logger {}

    @PostMapping("/baseline/{tableName}")
    suspend fun runBaseline(
        @PathVariable tableName: String,
        @RequestHeader("Authorization") authorization: String?
    ): BaselineResponse {
        checkToken(authorization)

        if (baselineService.isRunning(tableName)) {
            throw ResponseStatusException(HttpStatus.CONFLICT, "[$tableName] 베이스라인 이미 진행 중")
        }

        log.info { "[$tableName] 베이스라인 요청" }
        val rows = try {
            baselineService.run(tableName)
        } catch (e: IllegalArgumentException) {
            throw ResponseStatusException(HttpStatus.NOT_FOUND, e.message)
        } catch (e: IllegalStateException) {
            throw ResponseStatusException(HttpStatus.CONFLICT, e.message)
        }

        return BaselineResponse(tableName = tableName, rows = rows)
    }

    @GetMapping("/baseline/status")
    suspend fun baselineStatus(
        @RequestHeader("Authorization") authorization: String?
    ): BaselineStatusResponse {
        checkToken(authorization)
        return BaselineStatusResponse(running = baselineService.runningTableNames())
    }

    @GetMapping("/sync/status")
    suspend fun syncStatus(
        @RequestHeader("Authorization") authorization: String?
    ): List<SyncControlResponse> {
        checkToken(authorization)
        return controlRepo.findAll().map { ctrl ->
            SyncControlResponse(
                tableName       = ctrl.tableName,
                syncGroup       = ctrl.syncGroup,
                enabled         = ctrl.enabled,
                lastSyncVersion = ctrl.lastSyncVersion,
                baselineVersion = ctrl.baselineVersion,
                baselineAt      = ctrl.baselineAt?.toString(),
                baselineRowCnt  = ctrl.baselineRowCnt,
                lastError       = ctrl.lastError
            )
        }
    }

    private fun checkToken(authorization: String?) {
        val token = authorization?.removePrefix("Bearer ")?.trim()
        if (token != adminToken) {
            throw ResponseStatusException(HttpStatus.UNAUTHORIZED, "Invalid token")
        }
    }

    data class BaselineResponse(val tableName: String, val rows: Long)
    data class BaselineStatusResponse(val running: List<String>)
    data class SyncControlResponse(
        val tableName: String,
        val syncGroup: String,
        val enabled: Boolean,
        val lastSyncVersion: Long?,
        val baselineVersion: Long?,
        val baselineAt: String?,
        val baselineRowCnt: Long?,
        val lastError: String?
    )
}

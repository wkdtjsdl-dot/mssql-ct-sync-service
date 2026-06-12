package com.idrsys.ailis.ctsync.application.poller

import com.idrsys.ailis.ctsync.adapter.persistence.CtSyncControlRepository
import com.idrsys.ailis.ctsync.application.sync.TableSyncHandler
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional

/**
 * CT 변경분을 PG 트랜잭션 안에서 적용 + watermark 갱신.
 *
 * @Transactional("pgTransactionManager") — suspend 함수에 적용되어 R2DBC 트랜잭션으로 동작.
 * 핸들러 팬아웃(LabTestCode 4개 등)과 watermark 갱신이 하나의 트랜잭션으로 묶임.
 * 실패 시 롤백 → 다음 폴 사이클에 멱등 재시도.
 */
@Service
class CtApplyService(
    private val controlRepo: CtSyncControlRepository
) {

    @Transactional("pgTransactionManager")
    suspend fun applyInTransaction(
        handlers: List<TableSyncHandler>,
        changes: List<Map<String, Any?>>,
        tableName: String,
        currentVersion: Long
    ) {
        changes.forEach { row ->
            val op = row["SYS_CHANGE_OPERATION"] as? String ?: return@forEach
            handlers.forEach { handler ->
                when (op) {
                    "I", "U" -> handler.upsert(row)
                    "D"      -> handler.delete(row)
                }
            }
        }
        controlRepo.updateLastSync(tableName, currentVersion)
    }
}

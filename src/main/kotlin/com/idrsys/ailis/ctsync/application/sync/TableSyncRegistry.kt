package com.idrsys.ailis.ctsync.application.sync

import io.github.oshai.kotlinlogging.KotlinLogging
import org.springframework.stereotype.Component

@Component
class TableSyncRegistry(handlers: List<TableSyncHandler>) {

    private val log = KotlinLogging.logger {}

    /** mssqlTableName → 핸들러 목록 (팬아웃 지원) */
    val registry: Map<String, List<TableSyncHandler>> = handlers
        .groupBy { it.mssqlTableName }
        .also { log.info { "Registered CT sync handlers: ${it.keys}" } }

    fun find(tableName: String): List<TableSyncHandler>? = registry[tableName]
}

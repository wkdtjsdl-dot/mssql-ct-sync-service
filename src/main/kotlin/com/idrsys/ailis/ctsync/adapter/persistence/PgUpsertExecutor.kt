package com.idrsys.ailis.ctsync.adapter.persistence

import io.r2dbc.spi.Parameters
import kotlinx.coroutines.reactor.awaitSingleOrNull
import org.springframework.beans.factory.annotation.Qualifier
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.stereotype.Component

@Component
class PgUpsertExecutor(
    @Qualifier("PG_DB_CLIENT") private val databaseClient: DatabaseClient
) {

    suspend fun upsert(
        schema: String,
        table: String,
        pkColumns: List<String>,
        row: Map<String, Any?>,
        updateExcludeColumns: Set<String> = emptySet(),
        updateCondition: String? = null
    ) {
        if (row.isEmpty()) return

        val columns = row.keys.toList()
        val columnsSql = columns.joinToString(", ") { "\"$it\"" }
        val valuesSql = columns.indices.joinToString(", ") { ":p$it" }
        val updateSql = columns
            .filter { it !in pkColumns && it !in updateExcludeColumns }
            .joinToString(", ") { "\"$it\" = EXCLUDED.\"$it\"" }
        val conflictSql = pkColumns.joinToString(", ") { "\"$it\"" }
        val conditionSql = if (updateCondition != null) " WHERE $updateCondition" else ""

        var spec = databaseClient.sql(
            """
            INSERT INTO $schema.$table ($columnsSql)
            VALUES ($valuesSql)
            ON CONFLICT ($conflictSql) DO UPDATE SET $updateSql$conditionSql
            """.trimIndent()
        )

        columns.forEachIndexed { i, col ->
            spec = spec.bind("p$i", row[col] ?: Parameters.`in`(Any::class.java))
        }

        spec.fetch().rowsUpdated().awaitSingleOrNull()
    }

    suspend fun update(
        schema: String,
        table: String,
        setClauses: Map<String, Any?>,
        whereClauses: Map<String, Any?>
    ) {
        if (setClauses.isEmpty() || whereClauses.isEmpty()) return

        val setKeys = setClauses.keys.toList()
        val whereKeys = whereClauses.keys.toList()
        val setSql = setKeys.mapIndexed { i, col -> "\"$col\" = :s$i" }.joinToString(", ")
        val whereSql = whereKeys.mapIndexed { i, col -> "\"$col\" = :w$i" }.joinToString(" AND ")

        var spec = databaseClient.sql("UPDATE $schema.$table SET $setSql WHERE $whereSql")
        setKeys.forEachIndexed { i, col ->
            spec = spec.bind("s$i", setClauses[col] ?: Parameters.`in`(Any::class.java))
        }
        whereKeys.forEachIndexed { i, col ->
            spec = spec.bind("w$i", whereClauses[col] ?: throw IllegalArgumentException("WHERE value is null: $col"))
        }

        spec.fetch().rowsUpdated().awaitSingleOrNull()
    }

    suspend fun delete(
        schema: String,
        table: String,
        pkColumns: List<String>,
        row: Map<String, Any?>
    ) {
        if (row.isEmpty()) return

        val whereSql = pkColumns.mapIndexed { i, col -> "\"$col\" = :pk$i" }.joinToString(" AND ")

        var spec = databaseClient.sql("DELETE FROM $schema.$table WHERE $whereSql")

        pkColumns.forEachIndexed { i, col ->
            spec = spec.bind("pk$i", row[col] ?: throw IllegalArgumentException("PK value is null: $col"))
        }

        spec.fetch().rowsUpdated().awaitSingleOrNull()
    }
}

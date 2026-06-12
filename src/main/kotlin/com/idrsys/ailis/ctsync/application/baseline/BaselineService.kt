package com.idrsys.ailis.ctsync.application.baseline

import com.idrsys.ailis.ctsync.adapter.persistence.CtSyncControlRepository
import com.idrsys.ailis.ctsync.application.sync.TableSyncHandler
import com.idrsys.ailis.ctsync.application.sync.TableSyncRegistry
import com.idrsys.ailis.ctsync.infrastructure.transform.toRow
import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import kotlinx.coroutines.reactor.awaitSingleOrNull
import org.postgresql.copy.CopyManager
import org.postgresql.core.BaseConnection
import org.springframework.beans.factory.annotation.Qualifier
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import java.io.PipedInputStream
import java.io.PipedOutputStream
import java.math.BigDecimal
import java.sql.ResultSet
import java.time.LocalDate
import java.time.LocalDateTime
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executors
import javax.sql.DataSource

/**
 * 테이블별 베이스라인 (풀카피) 서비스.
 *
 * [일반 테이블]
 *   MSSQL SNAPSHOT 격리로 버전 캡처 → PG 트랜잭션: TRUNCATE + 핸들러 스트리밍 upsert + control 갱신
 *
 * [대형 테이블: LabRegResult, LabTransTotalCustomData]
 *   CopyManager로 staging 테이블에 선적재 (트랜잭션 밖)
 *   → PG 트랜잭션: TRUNCATE real + INSERT SELECT FROM staging + DROP staging + control 갱신
 *
 * [LabRegFile - 멀티타겟 대형]
 *   핸들러 스트리밍 방식 (복잡한 2테이블 라우팅 로직 유지)
 *   → 청크 단위 커밋 + 마지막 TRUNCATE는 베이스라인 시작 전 처리
 *
 * 중복 실행 방지: 인메모리 락 (파드 재시작 시 자동 해제)
 */
@Service
class BaselineService(
    private val registry: TableSyncRegistry,
    private val controlRepo: CtSyncControlRepository,
    @Qualifier("MSSQL_JDBC") private val mssqlJdbc: JdbcTemplate,
    @Qualifier("PG_DB_CLIENT") private val pgClient: DatabaseClient,
    @Qualifier("PG_JDBC_DATASOURCE") private val pgJdbcDs: DataSource,
) {
    private val log = KotlinLogging.logger {}

    // tableName → running 여부 (in-memory 락)
    private val runningTables = ConcurrentHashMap<String, Boolean>()

    // CopyManager 방식을 쓰는 대형 단순 테이블
    private val copyManagerTables = setOf("LabRegResult", "LabTransTotalCustomData")

    // 핸들러 스트리밍 방식의 대형 테이블 (멀티타겟)
    private val streamingLargeTables = setOf("LabRegFile")

    fun isRunning(tableName: String): Boolean = runningTables.containsKey(tableName)
    fun runningTableNames(): List<String> = runningTables.keys().toList()

    /**
     * 베이스라인 실행 진입점.
     * @return 적재 행수
     */
    suspend fun run(tableName: String): Long {
        if (runningTables.putIfAbsent(tableName, true) != null) {
            throw IllegalStateException("[$tableName] 베이스라인 이미 진행 중")
        }
        return try {
            execute(tableName)
        } finally {
            runningTables.remove(tableName)
        }
    }

    private suspend fun execute(tableName: String): Long {
        val handlers = registry.find(tableName)
            ?: throw IllegalArgumentException("[$tableName] 등록된 핸들러 없음")

        // MSSQL SNAPSHOT 격리로 CT 버전 캡처 + row count
        val (ctVersion, totalRows) = withContext(Dispatchers.IO) {
            captureVersionAndCount(tableName)
        }
        log.info { "[$tableName] 베이스라인 시작: ctVersion=$ctVersion, totalRows=$totalRows" }

        return when {
            tableName in copyManagerTables  -> runCopyManager(tableName, handlers, ctVersion, totalRows)
            tableName in streamingLargeTables -> runStreamingBaseline(tableName, handlers, ctVersion, chunkSize = 5_000)
            else                            -> runStreamingBaseline(tableName, handlers, ctVersion, chunkSize = 1_000)
        }
    }

    // -------------------------------------------------------------------------
    // 일반/대형-스트리밍 경로
    // -------------------------------------------------------------------------

    private suspend fun runStreamingBaseline(
        tableName: String,
        handlers: List<TableSyncHandler>,
        ctVersion: Long,
        chunkSize: Int
    ): Long {
        // 첫 청크 전에 TRUNCATE (단일 트랜잭션으로 묶기 어려운 멀티타겟도 여기서 처리)
        truncateTargets(handlers)

        var rowCnt = 0L
        val rows = mutableListOf<Map<String, Any?>>()

        withContext(Dispatchers.IO) {
            mssqlJdbc.query(
                "SELECT * FROM dbo.[$tableName] WITH (NOLOCK)"
            ) { rs: ResultSet ->
                rows.add(rs.toRow())
                if (rows.size >= chunkSize) {
                    val chunk = rows.toList()
                    rows.clear()
                    // 코루틴 컨텍스트로 전환해 suspend 함수 호출 불가 → 별도 처리
                    kotlinx.coroutines.runBlocking {
                        applyChunkInTransaction(handlers, chunk)
                    }
                    rowCnt += chunk.size
                    log.debug { "[$tableName] 스트리밍 진행: $rowCnt 행" }
                }
            }
        }

        // 나머지
        if (rows.isNotEmpty()) {
            applyChunkInTransaction(handlers, rows)
            rowCnt += rows.size
        }

        controlRepo.setBaseline(tableName, ctVersion, rowCnt)
        log.info { "[$tableName] 베이스라인 완료: $rowCnt 행, ctVersion=$ctVersion" }
        return rowCnt
    }

    @Transactional("pgTransactionManager")
    suspend fun applyChunkInTransaction(handlers: List<TableSyncHandler>, chunk: List<Map<String, Any?>>) {
        chunk.forEach { row -> handlers.forEach { it.upsert(row) } }
    }

    private suspend fun truncateTargets(handlers: List<TableSyncHandler>) {
        val targets = handlers.flatMap { it.baselineTruncateTables }.distinct()
        targets.forEach { (schema, table) ->
            pgClient.sql("TRUNCATE $schema.$table")
                .fetch().rowsUpdated()
                .awaitSingleOrNullKt()
            log.info { "TRUNCATE $schema.$table 완료" }
        }
    }

    // -------------------------------------------------------------------------
    // CopyManager 경로 (LabRegResult, LabTransTotalCustomData)
    // -------------------------------------------------------------------------

    private suspend fun runCopyManager(
        tableName: String,
        handlers: List<TableSyncHandler>,
        ctVersion: Long,
        totalRows: Long
    ): Long {
        val handler = handlers.first()
        val schema  = handler.targetSchema
        val table   = handler.targetTable
        val staging = "${table}_baseline_stg"

        log.info { "[$tableName] CopyManager 경로: staging=$staging" }

        // staging 테이블 생성 (인덱스 없이)
        withContext(Dispatchers.IO) {
            pgJdbcDs.connection.use { conn ->
                conn.createStatement().use { stmt ->
                    stmt.execute("DROP TABLE IF EXISTS $schema.$staging")
                    stmt.execute("CREATE TABLE $schema.$staging (LIKE $schema.$table INCLUDING DEFAULTS EXCLUDING INDEXES EXCLUDING CONSTRAINTS)")
                }
            }
        }

        // MSSQL → staging CopyManager 적재
        var rowCnt = 0L
        val executor = Executors.newSingleThreadExecutor()
        try {
            rowCnt = withContext(Dispatchers.IO) {
                pgJdbcDs.connection.use { pgConn ->
                    val copyManager = CopyManager(pgConn.unwrap(BaseConnection::class.java))
                    val colNames = getColumnNames(schema, table)
                    val copyInSql = "COPY $schema.$staging (${colNames.joinToString(", ") { "\"$it\"" }}) FROM STDIN WITH (FORMAT text, DELIMITER E'\\t', NULL '\\N')"

                    val pipe = PipedOutputStream()
                    val input = PipedInputStream(pipe, 1 shl 20)
                    var written = 0L

                    val writerFuture = executor.submit<Long> {
                        pipe.bufferedWriter(Charsets.UTF_8).use { writer ->
                            mssqlJdbc.query("SELECT * FROM dbo.[$tableName] WITH (NOLOCK)") { rs: ResultSet ->
                                val row = rs.toRow()
                                // handler로 변환된 PG 행이 아닌 raw MSSQL 행 → 핸들러 통해 매핑 필요
                                // CopyManager는 컬럼 매핑 복잡도 때문에 직접 row 쓰지 않고
                                // staging에 MSSQL raw 적재 후 handler 통해 INSERT SELECT 불가
                                // → 대신 TSV 행 직접 write (PG staging 컬럼 = MSSQL 컬럼명 기준)
                                val line = colNames.joinToString("\t") { col ->
                                    formatTsv(row[col])
                                }
                                writer.write(line)
                                writer.write("\n")
                                written++
                            }
                        }
                        pipe.close()
                        written
                    }

                    copyManager.copyIn(copyInSql, input)
                    writerFuture.get()
                }
            }

            log.info { "[$tableName] CopyManager staging 완료: $rowCnt 행" }

            // PG 트랜잭션: TRUNCATE real + INSERT SELECT + DROP staging + control
            swapStagingInTransaction(schema, table, staging, tableName, ctVersion, rowCnt)

        } finally {
            executor.shutdown()
            // staging 잔재 정리 (실패 케이스)
            withContext(Dispatchers.IO) {
                runCatching {
                    pgJdbcDs.connection.use { conn ->
                        conn.createStatement().use { it.execute("DROP TABLE IF EXISTS $schema.$staging") }
                    }
                }
            }
        }

        return rowCnt
    }

    @Transactional("pgTransactionManager")
    suspend fun swapStagingInTransaction(
        schema: String, table: String, staging: String,
        tableName: String, ctVersion: Long, rowCnt: Long
    ) {
        pgClient.sql("TRUNCATE $schema.$table").fetch().rowsUpdated().awaitSingleOrNullKt()
        pgClient.sql("INSERT INTO $schema.$table SELECT * FROM $schema.$staging")
            .fetch().rowsUpdated().awaitSingleOrNullKt()
        pgClient.sql("DROP TABLE IF EXISTS $schema.$staging").fetch().rowsUpdated().awaitSingleOrNullKt()
        controlRepo.setBaseline(tableName, ctVersion, rowCnt)
        log.info { "[$tableName] CopyManager swap 완료: $rowCnt 행, ctVersion=$ctVersion" }
    }

    // -------------------------------------------------------------------------
    // 유틸
    // -------------------------------------------------------------------------

    private fun captureVersionAndCount(tableName: String): Pair<Long, Long> {
        var version = 0L
        var count   = 0L
        mssqlJdbc.dataSource!!.connection.use { conn ->
            conn.transactionIsolation = com.microsoft.sqlserver.jdbc.ISQLServerConnection.TRANSACTION_SNAPSHOT
            conn.autoCommit = false
            try {
                conn.createStatement().use { stmt ->
                    stmt.executeQuery("SELECT CHANGE_TRACKING_CURRENT_VERSION()").use { rs ->
                        if (rs.next()) version = rs.getLong(1)
                    }
                    stmt.executeQuery("SELECT COUNT_BIG(*) FROM dbo.[$tableName] WITH (NOLOCK)").use { rs ->
                        if (rs.next()) count = rs.getLong(1)
                    }
                }
                conn.commit()
            } catch (e: Exception) {
                conn.rollback()
                throw e
            }
        }
        return version to count
    }

    private fun getColumnNames(schema: String, table: String): List<String> {
        return pgJdbcDs.connection.use { conn ->
            val rs = conn.metaData.getColumns(null, schema, table, null)
            val cols = mutableListOf<String>()
            while (rs.next()) cols.add(rs.getString("COLUMN_NAME"))
            cols
        }
    }

    private fun formatTsv(value: Any?): String = when (value) {
        null              -> "\\N"
        is String         -> value.replace("\\", "\\\\").replace("\t", "\\t").replace("\n", "\\n").replace("\r", "\\r")
        is LocalDate      -> value.toString()
        is LocalDateTime  -> value.toString()
        is Boolean        -> if (value) "t" else "f"
        is BigDecimal     -> value.toPlainString()
        else              -> value.toString()
    }

    // R2DBC awaitSingleOrNull Kotlin 확장 (suspend 아닌 컨텍스트에서 호출용)
    private suspend fun <T> reactor.core.publisher.Mono<T>.awaitSingleOrNullKt(): T? =
        this.awaitSingleOrNull()
}

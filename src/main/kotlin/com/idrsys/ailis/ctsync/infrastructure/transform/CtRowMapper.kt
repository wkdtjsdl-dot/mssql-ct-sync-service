package com.idrsys.ailis.ctsync.infrastructure.transform

import java.sql.ResultSet
import java.sql.Types
import java.time.LocalDate
import java.time.LocalDateTime

/**
 * JDBC ResultSet 행 → Map<String, Any?> 변환.
 *
 * 타입 처리 규칙:
 * - CHAR/NCHAR/VARCHAR/NVARCHAR/TEXT : trimEnd() (char(n) 우측 공백 패딩 제거)
 * - DATE                             : LocalDate  (getObject → LocalDate, TZ 무관)
 * - DATETIME/DATETIME2/SMALLDATETIME : LocalDateTime (getObject → LocalDateTime, TZ 변환 없음)
 * - BIT                              : Boolean
 * - TINYINT                          : Short
 * - SMALLINT/INT/BIGINT              : Short/Int/Long
 * - MONEY/SMALLMONEY/DECIMAL/NUMERIC : BigDecimal
 * - NULL                             : null (그대로)
 */
fun ResultSet.toRow(): Map<String, Any?> {
    val meta = metaData
    return (1..meta.columnCount).associate { i ->
        val colName = meta.getColumnName(i)
        val value: Any? = when (meta.getColumnType(i)) {
            Types.CHAR, Types.NCHAR,
            Types.VARCHAR, Types.NVARCHAR,
            Types.LONGVARCHAR, Types.LONGNVARCHAR ->
                getString(i)?.trimEnd()

            Types.DATE ->
                getObject(i, LocalDate::class.java)

            Types.TIMESTAMP, Types.TIMESTAMP_WITH_TIMEZONE ->
                getObject(i, LocalDateTime::class.java)

            Types.BIT, Types.BOOLEAN ->
                getObject(i)?.let {
                    when (it) {
                        is Boolean -> it
                        is Number  -> it.toInt() != 0
                        else       -> null
                    }
                }

            Types.TINYINT  -> getObject(i)?.let { (it as Number).toShort() }
            Types.SMALLINT -> getObject(i)?.let { (it as Number).toShort() }
            Types.INTEGER  -> getObject(i)?.let { (it as Number).toInt() }
            Types.BIGINT   -> getObject(i)?.let { (it as Number).toLong() }

            Types.DECIMAL, Types.NUMERIC,
            Types.FLOAT, Types.REAL, Types.DOUBLE ->
                getBigDecimal(i)

            else -> getObject(i)
        }
        colName to value
    }
}

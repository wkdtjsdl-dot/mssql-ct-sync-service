package com.idrsys.ailis.ctsync.infrastructure.transform

import org.springframework.stereotype.Component
import java.math.BigDecimal
import java.time.LocalDate
import java.time.LocalDateTime

/**
 * CT(JDBC) 환경용 얇은 타입 변환기.
 *
 * CtRowMapper가 이미 JDBC 네이티브 타입(LocalDate, LocalDateTime, Boolean 등)을 반환하므로
 * 대부분의 메서드는 단순 캐스팅. 핸들러 코드와의 인터페이스 호환성을 유지하기 위해 존재.
 */
@Component
class CtTypeTransformer {

    fun toLocalDate(value: Any?): LocalDate? = value as? LocalDate

    fun toLocalDateTime(value: Any?): LocalDateTime? = value as? LocalDateTime

    /** Debezium 시절 epochMillisToLocalDateTime과 동일 시그니처 — JDBC는 LocalDateTime 직접 반환 */
    fun epochMillisToLocalDateTime(value: Any?): LocalDateTime? = value as? LocalDateTime

    fun toBoolean(value: Any?): Boolean? = when (value) {
        is Boolean -> value
        is Number  -> value.toInt() != 0
        else       -> null
    }

    fun toDouble(value: Any?): Double? = when (value) {
        is Double     -> value
        is BigDecimal -> value.toDouble()
        is Number     -> value.toDouble()
        else          -> null
    }
}

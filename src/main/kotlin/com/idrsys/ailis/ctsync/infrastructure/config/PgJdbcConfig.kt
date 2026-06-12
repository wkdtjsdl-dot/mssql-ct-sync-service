package com.idrsys.ailis.ctsync.infrastructure.config

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import javax.sql.DataSource

/**
 * CopyManager 전용 PG JDBC DataSource.
 * R2DBC URL(r2dbc:postgresql://...) → JDBC URL(jdbc:postgresql://...)로 변환.
 */
@Configuration
class PgJdbcConfig(val datasourceList: AppConfig.DatasourceList) {

    @Bean("PG_JDBC_DATASOURCE")
    fun pgJdbcDataSource(): DataSource {
        val props = datasourceList.databases?.get("pg")?.get("master")
            ?: throw IllegalStateException("PG JDBC DB 접속정보가 설정되지 않았습니다.")
        val jdbcUrl = props.url.replace("r2dbc:postgresql://", "jdbc:postgresql://")
        return HikariDataSource(HikariConfig().apply {
            this.jdbcUrl    = jdbcUrl
            username        = props.username
            password        = props.password
            maximumPoolSize = 2
            minimumIdle     = 1
        })
    }
}

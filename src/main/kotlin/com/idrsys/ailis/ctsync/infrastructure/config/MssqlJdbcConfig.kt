package com.idrsys.ailis.ctsync.infrastructure.config

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import org.springframework.beans.factory.annotation.Qualifier
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.jdbc.core.JdbcTemplate
import javax.sql.DataSource

@Configuration
class MssqlJdbcConfig(val datasourceList: AppConfig.DatasourceList) {

    @Bean("MSSQL_DATASOURCE")
    fun mssqlDataSource(): DataSource {
        val props = datasourceList.databases?.get("mssql")?.get("master")
            ?: throw IllegalStateException("MSSQL DB 접속정보가 설정되지 않았습니다.")
        return HikariDataSource(HikariConfig().apply {
            jdbcUrl         = props.url
            username        = props.username
            password        = props.password
            maximumPoolSize = 3
            minimumIdle     = 1
            connectionTimeout = 30_000
            validationTimeout = 5_000
        })
    }

    @Bean("MSSQL_JDBC")
    fun mssqlJdbcTemplate(@Qualifier("MSSQL_DATASOURCE") dataSource: DataSource): JdbcTemplate =
        JdbcTemplate(dataSource)
}

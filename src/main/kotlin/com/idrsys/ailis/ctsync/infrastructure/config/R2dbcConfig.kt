package com.idrsys.ailis.ctsync.infrastructure.config

import io.r2dbc.pool.ConnectionPool
import io.r2dbc.pool.ConnectionPoolConfiguration
import io.r2dbc.spi.ConnectionFactories
import io.r2dbc.spi.ConnectionFactory
import io.r2dbc.spi.ConnectionFactoryOptions
import org.springframework.beans.factory.annotation.Qualifier
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.r2dbc.connection.R2dbcTransactionManager
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.transaction.ReactiveTransactionManager
import java.time.Duration

@Configuration
class R2dbcConfig(val datasourceList: AppConfig.DatasourceList) {

    private fun getConnectionFactory(dsProperty: AppConfig.DatasourceProperty): ConnectionFactory =
        ConnectionFactoryOptions.builder()
            .from(ConnectionFactoryOptions.parse(dsProperty.url))
            .option(ConnectionFactoryOptions.USER, dsProperty.username)
            .option(ConnectionFactoryOptions.PASSWORD, dsProperty.password)
            .build()
            .run {
                val configuration = ConnectionPoolConfiguration.builder(ConnectionFactories.get(this))
                    .maxLifeTime(Duration.ofSeconds(1800))
                    .maxIdleTime(Duration.ofSeconds(1800))
                    .initialSize(3)
                    .maxSize(10)
                    .validationQuery("SELECT 1")
                    .build()
                ConnectionPool(configuration)
            }

    @Bean("PG_CONN_FACTORY")
    fun pgConnectionFactory(): ConnectionFactory =
        datasourceList.databases
            ?.get("pg")?.get("master")
            ?.let { getConnectionFactory(it) }
            ?: throw IllegalStateException("PostgreSQL DB 접속정보가 설정되지 않았습니다.")

    @Bean("PG_DB_CLIENT")
    fun pgDatabaseClient(@Qualifier("PG_CONN_FACTORY") connectionFactory: ConnectionFactory): DatabaseClient =
        DatabaseClient.create(connectionFactory)

    @Bean("pgTransactionManager")
    fun pgTransactionManager(@Qualifier("PG_CONN_FACTORY") connectionFactory: ConnectionFactory): ReactiveTransactionManager =
        R2dbcTransactionManager(connectionFactory)
}

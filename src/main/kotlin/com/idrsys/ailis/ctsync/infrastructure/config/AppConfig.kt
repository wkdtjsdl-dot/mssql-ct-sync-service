package com.idrsys.ailis.ctsync.infrastructure.config

import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.annotation.Configuration

@Configuration
@EnableConfigurationProperties(value = [AppConfig.DatasourceList::class])
class AppConfig {

    @ConfigurationProperties(prefix = "datasource")
    data class DatasourceList(val databases: Map<String, Map<String, DatasourceProperty>>? = null)

    data class DatasourceProperty(val url: String, val username: String, val password: String)
}

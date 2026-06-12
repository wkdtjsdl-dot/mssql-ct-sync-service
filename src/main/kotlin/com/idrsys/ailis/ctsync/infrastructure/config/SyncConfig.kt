package com.idrsys.ailis.ctsync.infrastructure.config

import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.stereotype.Component

@Component
@ConfigurationProperties(prefix = "sync")
class SyncConfig {
    var pollingIntervalMs: Long = 30000
}

package com.idrsys.ailis.ctsync

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication
import org.springframework.scheduling.annotation.EnableScheduling

@SpringBootApplication
@EnableScheduling
class MssqlCtSyncServiceApplication

fun main(args: Array<String>) {
    runApplication<MssqlCtSyncServiceApplication>(*args)
}

package com.dryrun.consumer

import com.fasterxml.jackson.databind.ObjectMapper
import java.io.PrintStream
import java.time.Instant

// Logs estruturados JSON (RNF4): timestamp, level, service, batchId, transactionId, message.
class JsonLogger(
    private val service: String = "consumer",
    private val out: PrintStream = System.out,
    private val mapper: ObjectMapper = ObjectMapper(),
) {
    fun info(
        message: String,
        batchId: String? = null,
        transactionId: String? = null,
        extra: Map<String, Any?> = emptyMap(),
    ) = log("INFO", message, batchId, transactionId, extra)

    fun warn(
        message: String,
        batchId: String? = null,
        transactionId: String? = null,
        extra: Map<String, Any?> = emptyMap(),
    ) = log("WARN", message, batchId, transactionId, extra)

    fun error(
        message: String,
        batchId: String? = null,
        transactionId: String? = null,
        extra: Map<String, Any?> = emptyMap(),
    ) = log("ERROR", message, batchId, transactionId, extra)

    private fun log(
        level: String,
        message: String,
        batchId: String?,
        transactionId: String?,
        extra: Map<String, Any?>,
    ) {
        val entry = LinkedHashMap<String, Any?>()
        entry["timestamp"] = Instant.now().toString()
        entry["level"] = level
        entry["service"] = service
        if (batchId != null) entry["batchId"] = batchId
        if (transactionId != null) entry["transactionId"] = transactionId
        entry["message"] = message
        entry.putAll(extra)
        out.println(mapper.writeValueAsString(entry))
    }
}

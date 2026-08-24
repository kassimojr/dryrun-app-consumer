package com.dryrun.consumer

import com.fasterxml.jackson.databind.ObjectMapper
import java.io.PrintStream

// Métricas no formato CloudWatch Embedded Metric Format (EMF),
// emitidas no stdout e coletadas pelo agente de logs (namespace Dryrun).
class EmfMetrics(
    private val namespace: String = "Dryrun",
    private val service: String = "consumer",
    private val out: PrintStream = System.out,
    private val mapper: ObjectMapper = ObjectMapper(),
    private val clock: () -> Long = { System.currentTimeMillis() },
) {
    fun emit(
        metricName: String,
        value: Double,
        unit: String = "Count",
        dimensions: Map<String, String> = emptyMap(),
    ) {
        val allDimensions = linkedMapOf("Service" to service).apply { putAll(dimensions) }
        val entry = LinkedHashMap<String, Any?>()
        entry["_aws"] =
            mapOf(
                "Timestamp" to clock(),
                "CloudWatchMetrics" to
                    listOf(
                        mapOf(
                            "Namespace" to namespace,
                            "Dimensions" to listOf(allDimensions.keys.toList()),
                            "Metrics" to listOf(mapOf("Name" to metricName, "Unit" to unit)),
                        ),
                    ),
            )
        entry.putAll(allDimensions)
        entry[metricName] = value
        out.println(mapper.writeValueAsString(entry))
    }

    fun reportsWritten(batchId: String) = emit("ReportsWritten", 1.0, dimensions = mapOf("BatchId" to batchId))

    fun eventsConsumed(count: Int) = emit("EventsConsumed", count.toDouble())
}

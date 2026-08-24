package com.dryrun.consumer

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.readValue
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import org.apache.kafka.clients.consumer.Consumer
import java.time.Duration
import java.util.concurrent.atomic.AtomicBoolean

// Loop principal: poll -> agrega por batchId -> flush (30s ou 1000 eventos)
// -> regrava relatórios no S3 -> commit manual dos offsets.
class ConsumerLoop(
    private val consumer: Consumer<String, String>,
    private val aggregator: BatchAggregator,
    private val reportWriter: ReportSink,
    private val config: Config,
    private val logger: JsonLogger = JsonLogger(),
    private val metrics: EmfMetrics = EmfMetrics(),
    private val clock: () -> Long = { System.currentTimeMillis() },
) {
    private val running = AtomicBoolean(true)
    private val mapper = ObjectMapper().registerKotlinModule()
    private var lastFlushAt = clock()

    fun stop() {
        running.set(false)
        consumer.wakeup()
    }

    fun run() {
        consumer.subscribe(listOf(config.topic))
        logger.info("Consumer started", extra = mapOf("topic" to config.topic, "groupId" to config.groupId))
        try {
            while (running.get()) {
                val records = consumer.poll(Duration.ofSeconds(1))
                var consumed = 0
                for (record in records) {
                    val event = parse(record.value()) ?: continue
                    aggregator.aggregate(event)
                    consumed += 1
                }
                if (consumed > 0) metrics.eventsConsumed(consumed)
                if (shouldFlush()) flush()
            }
        } catch (e: org.apache.kafka.common.errors.WakeupException) {
            if (running.get()) throw e
        } finally {
            runCatching { flush() }
            consumer.close()
            logger.info("Consumer stopped")
        }
    }

    fun shouldFlush(): Boolean {
        if (aggregator.pendingEvents == 0) return false
        val elapsedMs = clock() - lastFlushAt
        return aggregator.pendingEvents >= config.flushMaxEvents ||
            elapsedMs >= config.flushIntervalSeconds * 1000
    }

    // Regrava o relatório de cada batchId e só então commita os offsets.
    fun flush() {
        if (aggregator.pendingEvents == 0) {
            lastFlushAt = clock()
            return
        }
        for (batchId in aggregator.batchIds()) {
            val report = aggregator.report(batchId) ?: continue
            val key = reportWriter.write(report)
            metrics.reportsWritten(batchId)
            logger.info(
                "Report written",
                batchId = batchId,
                extra = mapOf("key" to key, "totalProcessed" to report.totalProcessed),
            )
        }
        aggregator.markFlushed()
        consumer.commitSync()
        lastFlushAt = clock()
    }

    private fun parse(value: String): ProcessedEvent? =
        try {
            mapper.readValue<ProcessedEvent>(value)
        } catch (e: Exception) {
            logger.warn("Malformed event skipped", extra = mapOf("error" to e.message))
            null
        }
}

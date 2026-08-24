package com.dryrun.consumer

import org.apache.kafka.clients.consumer.MockConsumer
import org.apache.kafka.clients.consumer.OffsetResetStrategy
import org.junit.jupiter.api.Test
import java.math.BigDecimal
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class ConsumerLoopFlushTest {
    private val config =
        Config(
            kafkaBootstrap = "localhost:9092",
            topic = "transactions.processed",
            groupId = "dryrun-consumer",
            reportsBucket = "dryrun-reports-test",
            awsRegion = "us-east-1",
            flushIntervalSeconds = 30,
            flushMaxEvents = 1000,
            useIamAuth = false,
        )

    private fun event(id: String) =
        ProcessedEvent(
            transactionId = id,
            transactionType = "PIX",
            amount = BigDecimal("10.00"),
            timestamp = "2024-01-15T10:30:00Z",
            customerId = "cust_1",
            batchId = "batch-1",
        )

    private fun loop(
        aggregator: BatchAggregator,
        sink: ReportSink,
        clock: () -> Long,
    ): ConsumerLoop {
        val consumer = MockConsumer<String, String>(OffsetResetStrategy.EARLIEST)
        return ConsumerLoop(consumer, aggregator, sink, config, clock = clock)
    }

    @Test
    fun `does not flush before interval or max events`() {
        var now = 0L
        val agg = BatchAggregator()
        val loop = loop(agg, { "key" }, { now })
        agg.aggregate(event("tx_1"))
        now = 29_000
        assertFalse(loop.shouldFlush())
    }

    @Test
    fun `flushes when interval elapsed`() {
        var now = 0L
        val agg = BatchAggregator()
        val loop = loop(agg, { "key" }, { now })
        agg.aggregate(event("tx_1"))
        now = 30_000
        assertTrue(loop.shouldFlush())
    }

    @Test
    fun `flushes when max events reached`() {
        val agg = BatchAggregator()
        val loop = loop(agg, { "key" }, { 0L })
        repeat(1000) { agg.aggregate(event("tx_$it")) }
        assertTrue(loop.shouldFlush())
    }

    @Test
    fun `does not flush when nothing pending`() {
        val agg = BatchAggregator()
        val loop = loop(agg, { "key" }, { 999_999L })
        assertFalse(loop.shouldFlush())
    }

    @Test
    fun `flush writes one report per batch and resets counter`() {
        val written = mutableListOf<String>()
        val agg = BatchAggregator()
        val sink =
            ReportSink { r ->
                written += r.batchId
                "reports/${r.batchId}.json"
            }
        val loop = loop(agg, sink, { 0L })
        agg.aggregate(event("tx_1"))
        agg.aggregate(event("tx_2").copy(batchId = "batch-2"))
        loop.flush()
        assertEquals(listOf("batch-1", "batch-2"), written)
        assertEquals(0, agg.pendingEvents)
    }
}

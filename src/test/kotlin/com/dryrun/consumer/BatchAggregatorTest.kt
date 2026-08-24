package com.dryrun.consumer

import org.junit.jupiter.api.Test
import java.math.BigDecimal
import java.time.Instant
import kotlin.test.assertEquals
import kotlin.test.assertNull

class BatchAggregatorTest {
    private fun event(
        batchId: String = "batch-1",
        type: String = "PIX",
        amount: String = "100.00",
        id: String = "tx_1",
    ) = ProcessedEvent(
        transactionId = id,
        transactionType = type,
        amount = BigDecimal(amount),
        timestamp = "2024-01-15T10:30:00Z",
        customerId = "cust_1",
        batchId = batchId,
    )

    @Test
    fun `aggregates totals by type`() {
        val agg = BatchAggregator()
        agg.aggregate(event(type = "PIX", amount = "100.00", id = "tx_1"))
        agg.aggregate(event(type = "PIX", amount = "50.50", id = "tx_2"))
        agg.aggregate(event(type = "TED", amount = "200.00", id = "tx_3"))

        val report = agg.report("batch-1", Instant.parse("2026-08-10T12:05:00Z"))!!
        assertEquals(3, report.totalProcessed)
        assertEquals(BigDecimal("350.50"), report.totalAmount)
        assertEquals(BigDecimal("116.83"), report.avgAmount)

        val pix = report.totalsByType.getValue("PIX")
        assertEquals(2, pix.count)
        assertEquals(BigDecimal("150.50"), pix.totalAmount)
        assertEquals(BigDecimal("75.25"), pix.avgAmount)

        val ted = report.totalsByType.getValue("TED")
        assertEquals(1, ted.count)
        assertEquals(BigDecimal("200.00"), ted.totalAmount)
        assertEquals(BigDecimal("200.00"), ted.avgAmount)
    }

    @Test
    fun `keeps batches independent`() {
        val agg = BatchAggregator()
        agg.aggregate(event(batchId = "batch-1", amount = "10.00"))
        agg.aggregate(event(batchId = "batch-2", amount = "20.00"))

        assertEquals(setOf("batch-1", "batch-2"), agg.batchIds())
        assertEquals(BigDecimal("10.00"), agg.report("batch-1")!!.totalAmount)
        assertEquals(BigDecimal("20.00"), agg.report("batch-2")!!.totalAmount)
    }

    @Test
    fun `returns null for unknown batch`() {
        assertNull(BatchAggregator().report("missing"))
    }

    @Test
    fun `avg rounds half up to 2 decimals`() {
        val agg = BatchAggregator()
        agg.aggregate(event(amount = "10.00", id = "tx_1"))
        agg.aggregate(event(amount = "10.01", id = "tx_2"))
        agg.aggregate(event(amount = "10.01", id = "tx_3"))
        val report = agg.report("batch-1")!!
        assertEquals(BigDecimal("10.01"), report.avgAmount)
    }

    @Test
    fun `markFlushed resets pending counter but keeps aggregates`() {
        val agg = BatchAggregator()
        agg.aggregate(event(amount = "10.00"))
        assertEquals(1, agg.pendingEvents)
        agg.markFlushed()
        assertEquals(0, agg.pendingEvents)
        // consolidação continua acumulada (regravação do relatório)
        agg.aggregate(event(amount = "5.00", id = "tx_2"))
        assertEquals(BigDecimal("15.00"), agg.report("batch-1")!!.totalAmount)
    }
}

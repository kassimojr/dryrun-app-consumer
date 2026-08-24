package com.dryrun.consumer

import java.math.BigDecimal
import java.math.RoundingMode
import java.time.Instant

// Agregação em memória por batchId. Regravar o relatório com os mesmos
// eventos produz o mesmo resultado (idempotente por chave determinística).
class BatchAggregator {
    private data class Accumulator(
        var count: Long = 0,
        var totalAmount: BigDecimal = BigDecimal.ZERO,
    )

    private val batches = LinkedHashMap<String, LinkedHashMap<String, Accumulator>>()
    private var eventsSinceFlush = 0

    val pendingEvents: Int
        get() = eventsSinceFlush

    fun aggregate(event: ProcessedEvent) {
        val byType = batches.getOrPut(event.batchId) { LinkedHashMap() }
        val acc = byType.getOrPut(event.transactionType) { Accumulator() }
        acc.count += 1
        acc.totalAmount = acc.totalAmount.add(event.amount)
        eventsSinceFlush += 1
    }

    fun batchIds(): Set<String> = batches.keys.toSet()

    fun report(
        batchId: String,
        generatedAt: Instant = Instant.now(),
    ): Report? {
        val byType = batches[batchId] ?: return null
        val totalsByType =
            byType.mapValues { (_, acc) ->
                TypeTotals(
                    count = acc.count,
                    totalAmount = acc.totalAmount.setScale(2, RoundingMode.HALF_UP),
                    avgAmount = avg(acc.totalAmount, acc.count),
                )
            }
        val totalProcessed = byType.values.sumOf { it.count }
        val totalAmount = byType.values.fold(BigDecimal.ZERO) { s, a -> s.add(a.totalAmount) }
        return Report(
            batchId = batchId,
            generatedAt = generatedAt.toString(),
            totalsByType = totalsByType,
            totalProcessed = totalProcessed,
            totalAmount = totalAmount.setScale(2, RoundingMode.HALF_UP),
            avgAmount = avg(totalAmount, totalProcessed),
        )
    }

    fun markFlushed() {
        eventsSinceFlush = 0
    }

    private fun avg(
        total: BigDecimal,
        count: Long,
    ): BigDecimal =
        if (count == 0L) {
            BigDecimal.ZERO.setScale(2)
        } else {
            total.divide(BigDecimal.valueOf(count), 2, RoundingMode.HALF_UP)
        }
}

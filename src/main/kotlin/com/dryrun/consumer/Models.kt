package com.dryrun.consumer

import com.fasterxml.jackson.annotation.JsonIgnoreProperties
import java.math.BigDecimal

// Evento processado recebido do tópico MSK (camelCase, schemaVersion 1).
@JsonIgnoreProperties(ignoreUnknown = true)
data class ProcessedEvent(
    val transactionId: String,
    val transactionType: String,
    val amount: BigDecimal,
    val timestamp: String,
    val customerId: String,
    val metadata: Map<String, Any?>? = null,
    val processedAt: String? = null,
    val classification: String? = null,
    val batchId: String,
    val schemaVersion: String? = null,
)

data class TypeTotals(
    val count: Long,
    val totalAmount: BigDecimal,
    val avgAmount: BigDecimal,
)

// Relatório consolidado gravado em reports/<batchId>.json.
data class Report(
    val batchId: String,
    val generatedAt: String,
    val totalsByType: Map<String, TypeTotals>,
    val totalProcessed: Long,
    val totalAmount: BigDecimal,
    val avgAmount: BigDecimal,
)

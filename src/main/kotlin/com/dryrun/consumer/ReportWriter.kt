package com.dryrun.consumer

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.SerializationFeature
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import software.amazon.awssdk.core.sync.RequestBody
import software.amazon.awssdk.services.s3.S3Client
import software.amazon.awssdk.services.s3.model.PutObjectRequest

fun interface ReportSink {
    fun write(report: Report): String
}

// Grava o relatório com chave determinística reports/<batchId>.json
// (regravável => idempotente).
class ReportWriter(
    private val s3: S3Client,
    private val bucket: String,
    private val mapper: ObjectMapper = ObjectMapper().registerKotlinModule().enable(SerializationFeature.INDENT_OUTPUT),
) : ReportSink {
    override fun write(report: Report): String {
        val key = "reports/${report.batchId}.json"
        val body = mapper.writeValueAsBytes(report)
        s3.putObject(
            PutObjectRequest.builder()
                .bucket(bucket)
                .key(key)
                .contentType("application/json")
                .build(),
            RequestBody.fromBytes(body),
        )
        return key
    }
}

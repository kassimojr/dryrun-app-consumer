package com.dryrun.consumer

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.serialization.StringSerializer
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.testcontainers.containers.localstack.LocalStackContainer
import org.testcontainers.junit.jupiter.Testcontainers
import org.testcontainers.redpanda.RedpandaContainer
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider
import software.amazon.awssdk.regions.Region
import software.amazon.awssdk.services.s3.S3Client
import software.amazon.awssdk.services.s3.model.CreateBucketRequest
import software.amazon.awssdk.services.s3.model.GetObjectRequest
import java.math.BigDecimal
import java.util.Properties
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

// Integração: Redpanda (Kafka) + LocalStack (S3) cobrindo consumo -> relatório
// e regravação idempotente do mesmo batchId.
@Testcontainers
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ConsumerIntegrationTest {
    private val redpanda = RedpandaContainer("docker.redpanda.com/redpandadata/redpanda:v24.2.7")
    private val localstack =
        LocalStackContainer(
            org.testcontainers.utility.DockerImageName.parse("localstack/localstack:3.8"),
        ).withServices(LocalStackContainer.Service.S3)

    private val bucket = "dryrun-reports-000000000000"
    private val topic = "transactions.processed"
    private val mapper = ObjectMapper().registerKotlinModule()

    init {
        redpanda.start()
        localstack.start()
    }

    @AfterAll
    fun tearDown() {
        redpanda.stop()
        localstack.stop()
    }

    private fun s3Client(): S3Client =
        S3Client.builder()
            .endpointOverride(localstack.getEndpointOverride(LocalStackContainer.Service.S3))
            .region(Region.of(localstack.region))
            .credentialsProvider(
                StaticCredentialsProvider.create(
                    AwsBasicCredentials.create(localstack.accessKey, localstack.secretKey),
                ),
            )
            .forcePathStyle(true)
            .build()

    private fun producer(): KafkaProducer<String, String> {
        val props = Properties()
        props[ProducerConfig.BOOTSTRAP_SERVERS_CONFIG] = redpanda.bootstrapServers
        props[ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG] = StringSerializer::class.java.name
        props[ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG] = StringSerializer::class.java.name
        return KafkaProducer(props)
    }

    private fun eventJson(
        id: String,
        type: String,
        amount: String,
        batchId: String,
    ): String =
        mapper.writeValueAsString(
            mapOf(
                "transactionId" to id,
                "transactionType" to type,
                "amount" to BigDecimal(amount),
                "timestamp" to "2024-01-15T10:30:00Z",
                "customerId" to "cust_123",
                "metadata" to mapOf("channel" to "mobile"),
                "processedAt" to "2026-08-10T12:00:00Z",
                "classification" to "credito",
                "batchId" to batchId,
                "schemaVersion" to "1",
            ),
        )

    private fun runLoopUntilReport(
        config: Config,
        expectedEvents: Int,
    ) {
        val consumer = KafkaConsumer<String, String>(kafkaProperties(config))
        val aggregator = BatchAggregator()
        val writer = ReportWriter(s3Client(), bucket)
        val loop = ConsumerLoop(consumer, aggregator, writer, config)
        val executor = Executors.newSingleThreadExecutor()
        val future = executor.submit { loop.run() }
        val deadline = System.currentTimeMillis() + 60_000
        // aguarda o flush acontecer (relatório gravado) e então para o loop
        while (System.currentTimeMillis() < deadline) {
            Thread.sleep(500)
            if (readReportOrNull("batch-it-001")?.totalProcessed == expectedEvents.toLong()) break
        }
        loop.stop()
        future.get(30, TimeUnit.SECONDS)
        executor.shutdown()
    }

    private fun readReportOrNull(batchId: String): Report? =
        try {
            val bytes =
                s3Client().getObjectAsBytes(
                    GetObjectRequest.builder().bucket(bucket).key("reports/$batchId.json").build(),
                ).asByteArray()
            mapper.readValue(bytes, Report::class.java)
        } catch (e: Exception) {
            null
        }

    @Test
    fun `consumes events and writes idempotent report to s3`() {
        s3Client().createBucket(CreateBucketRequest.builder().bucket(bucket).build())
        val batchId = "batch-it-001"
        producer().use { p ->
            p.send(ProducerRecord(topic, "cust_123", eventJson("tx_001", "PIX", "150.50", batchId)))
            p.send(ProducerRecord(topic, "cust_123", eventJson("tx_002", "PIX", "49.50", batchId)))
            p.send(ProducerRecord(topic, "cust_123", eventJson("tx_003", "TED", "300.00", batchId)))
            p.flush()
        }

        val config =
            Config(
                kafkaBootstrap = redpanda.bootstrapServers,
                topic = topic,
                groupId = "dryrun-consumer",
                reportsBucket = bucket,
                awsRegion = localstack.region,
                flushIntervalSeconds = 2,
                flushMaxEvents = 1000,
                useIamAuth = false,
            )
        runLoopUntilReport(config, expectedEvents = 3)

        val report = readReportOrNull(batchId)!!
        assertEquals(3, report.totalProcessed)
        assertEquals(BigDecimal("500.00"), report.totalAmount)
        assertEquals(BigDecimal("166.67"), report.avgAmount)
        assertEquals(2, report.totalsByType.getValue("PIX").count)
        assertEquals(BigDecimal("100.00"), report.totalsByType.getValue("PIX").avgAmount)
        assertEquals(BigDecimal("300.00"), report.totalsByType.getValue("TED").totalAmount)

        // Regravação idempotente: novo consumer group relê tudo (auto.offset.reset=earliest)
        // e regrava a mesma chave com o mesmo conteúdo consolidado.
        val configReplay = config.copy(groupId = "dryrun-consumer-replay")
        runLoopUntilReport(configReplay, expectedEvents = 3)

        val replayed = readReportOrNull(batchId)!!
        assertEquals(report.totalProcessed, replayed.totalProcessed)
        assertEquals(report.totalAmount, replayed.totalAmount)
        assertEquals(report.totalsByType, replayed.totalsByType)
    }
}

package com.dryrun.consumer

import org.apache.kafka.clients.CommonClientConfigs
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.config.SaslConfigs
import org.apache.kafka.common.serialization.StringDeserializer
import software.amazon.awssdk.regions.Region
import software.amazon.awssdk.services.s3.S3Client
import java.util.Properties

fun kafkaProperties(config: Config): Properties {
    val props = Properties()
    props[ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG] = config.kafkaBootstrap
    props[ConsumerConfig.GROUP_ID_CONFIG] = config.groupId
    props[ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG] = StringDeserializer::class.java.name
    props[ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG] = StringDeserializer::class.java.name
    props[ConsumerConfig.AUTO_OFFSET_RESET_CONFIG] = "earliest"
    props[ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG] = "false"
    if (config.useIamAuth) {
        // SASL/IAM para MSK (aws-msk-iam-auth).
        props[CommonClientConfigs.SECURITY_PROTOCOL_CONFIG] = "SASL_SSL"
        props[SaslConfigs.SASL_MECHANISM] = "AWS_MSK_IAM"
        props[SaslConfigs.SASL_JAAS_CONFIG] =
            "software.amazon.msk.auth.iam.IAMLoginModule required;"
        props[SaslConfigs.SASL_CLIENT_CALLBACK_HANDLER_CLASS] =
            "software.amazon.msk.auth.iam.IAMClientCallbackHandler"
    }
    return props
}

fun main() {
    val config = Config.fromEnv()
    val logger = JsonLogger()
    val consumer = KafkaConsumer<String, String>(kafkaProperties(config))
    val s3 = S3Client.builder().region(Region.of(config.awsRegion)).build()
    val loop =
        ConsumerLoop(
            consumer = consumer,
            aggregator = BatchAggregator(),
            reportWriter = ReportWriter(s3, config.reportsBucket),
            config = config,
            logger = logger,
        )
    Runtime.getRuntime().addShutdownHook(
        Thread {
            logger.info("Shutdown requested")
            loop.stop()
        },
    )
    loop.run()
}

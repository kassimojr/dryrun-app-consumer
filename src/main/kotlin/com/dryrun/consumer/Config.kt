package com.dryrun.consumer

// Configuração da aplicação via variáveis de ambiente.
data class Config(
    val kafkaBootstrap: String,
    val topic: String,
    val groupId: String,
    val reportsBucket: String,
    val awsRegion: String,
    val flushIntervalSeconds: Long,
    val flushMaxEvents: Int,
    val useIamAuth: Boolean,
) {
    companion object {
        fun fromEnv(env: Map<String, String> = System.getenv()): Config =
            Config(
                kafkaBootstrap = env["KAFKA_BOOTSTRAP"] ?: error("KAFKA_BOOTSTRAP is required"),
                topic = env["TOPIC"] ?: "transactions.processed",
                groupId = env["GROUP_ID"] ?: "dryrun-consumer",
                reportsBucket = env["REPORTS_BUCKET"] ?: error("REPORTS_BUCKET is required"),
                awsRegion = env["AWS_REGION"] ?: "us-east-1",
                flushIntervalSeconds = env["FLUSH_INTERVAL_SECONDS"]?.toLong() ?: 30L,
                flushMaxEvents = env["FLUSH_MAX_EVENTS"]?.toInt() ?: 1000,
                useIamAuth = env["KAFKA_IAM_AUTH"]?.toBoolean() ?: true,
            )
    }
}

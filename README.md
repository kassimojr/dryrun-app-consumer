# dryrun-app-consumer

Aplicação **consumer** (Kotlin/JDK 21) do desafio *Dry-Run — Processamento Lote EKS + MSK (versão SQS)*.

Consome eventos processados do tópico MSK `transactions.processed`, consolida por `batchId`
em memória e regrava o relatório em `s3://dryrun-reports-<account_id>/reports/<batchId>.json`
(chave determinística ⇒ idempotente).

## Arquitetura

```
MSK (transactions.processed)
        │  kafka-clients + SASL/IAM (aws-msk-iam-auth)
        ▼
ConsumerLoop (group.id=dryrun-consumer, auto.offset.reset=earliest, commit manual)
        │  agrega por batchId (totalsByType, totais, médias)
        ▼
Flush a cada 30s OU 1000 eventos
        │  1) regrava reports/<batchId>.json no S3 (PutObject)
        │  2) commitSync dos offsets
        ▼
S3 (dryrun-reports-<account_id>)
```

Componentes principais (`src/main/kotlin/com/dryrun/consumer/`):

| Arquivo | Papel |
|---|---|
| `Main.kt` | bootstrap: config, KafkaConsumer (SASL/IAM), S3Client, shutdown hook |
| `ConsumerLoop.kt` | poll → agrega → flush (30s ou 1000 eventos) → S3 → commit manual |
| `BatchAggregator.kt` | agregação em memória por `batchId` (count/totalAmount/avgAmount por tipo) |
| `ReportWriter.kt` | `PutObject` determinístico `reports/<batchId>.json` |
| `JsonLogger.kt` | logs estruturados JSON (`timestamp`, `level`, `service`, `batchId`, `transactionId`, `message`) |
| `EmfMetrics.kt` | métricas EMF, namespace `Dryrun` (`ReportsWritten`, `EventsConsumed`) |

### Idempotência

- Chave S3 determinística por `batchId`: regravar produz o mesmo resultado;
- Offsets só são commitados **após** o flush dos relatórios: em caso de crash, os eventos
  são relidos e o relatório é regravado com o mesmo conteúdo consolidado.

## Configuração (variáveis de ambiente)

| Variável | Default | Descrição |
|---|---|---|
| `KAFKA_BOOTSTRAP` | — (obrigatória) | brokers MSK (SASL/IAM) |
| `TOPIC` | `transactions.processed` | tópico consumido |
| `GROUP_ID` | `dryrun-consumer` | consumer group |
| `REPORTS_BUCKET` | — (obrigatória) | bucket `dryrun-reports-<account_id>` |
| `AWS_REGION` | `us-east-1` | região AWS |
| `FLUSH_INTERVAL_SECONDS` | `30` | intervalo máximo entre flushes |
| `FLUSH_MAX_EVENTS` | `1000` | eventos que forçam flush |
| `KAFKA_IAM_AUTH` | `true` | desabilitar (`false`) para Kafka local/testes |

## Build e testes

Requisitos: JDK 21 (Docker para os testes de integração).

```bash
./gradlew ktlintCheck   # lint
./gradlew test          # unitários (agregação, médias, flush) + integração
./gradlew build         # tudo
./gradlew fatJar        # jar executável build/libs/*-all.jar
```

Os testes de integração usam Testcontainers (Redpanda como Kafka + LocalStack S3) e cobrem
consumo → relatório no S3 e a regravação idempotente do mesmo `batchId`.

## Docker

```bash
docker build -t dryrun-consumer .
```

## Infra (`infra/`)

Terraform (backend S3, key `dryrun-app-consumer/terraform.tfstate`):

- ECR `dryrun-consumer` (scan on push, tags imutáveis);
- Role IRSA `dryrun-consumer` para o service account `consumer` (ns `dryrun`):
  leitura MSK no tópico `transactions.processed`, `s3:PutObject` em
  `dryrun-reports-*/reports/*`, CloudWatch Logs (`/dryrun/app/consumer`) e
  `cloudwatch:PutMetricData` (namespace `Dryrun`).

Validação local (sem credenciais):

```bash
cd infra
terraform fmt -check -recursive
terraform init -backend=false
terraform validate
```

## Runbook de deploy

Pré-requisitos: `dryrun-infra-core`, `dryrun-infra-msk` e `dryrun-infra-eks` aplicados.

1. **Infra da app** (informe os outputs do EKS/MSK):

   ```bash
   cd infra
   terraform init -backend-config="bucket=dryrun-terraform-state-<account_id>" \
     -backend-config="region=us-east-1" \
     -backend-config="dynamodb_table=dryrun-terraform-lock"
   terraform apply \
     -var eks_oidc_provider_arn=<arn> \
     -var eks_oidc_provider_url=<url-sem-https> \
     -var msk_cluster_arn=<arn>
   ```

2. **Imagem**:

   ```bash
   aws ecr get-login-password | docker login --username AWS --password-stdin <account_id>.dkr.ecr.us-east-1.amazonaws.com
   docker build -t <account_id>.dkr.ecr.us-east-1.amazonaws.com/dryrun-consumer:v1 .
   docker push <account_id>.dkr.ecr.us-east-1.amazonaws.com/dryrun-consumer:v1
   ```

3. **Kubernetes** (substitua `<ACCOUNT_ID>` e o bootstrap do MSK nos manifests):

   ```bash
   kubectl apply -f infra/k8s/serviceaccount.yaml
   kubectl apply -f infra/k8s/deployment.yaml
   kubectl -n dryrun rollout status deploy/consumer
   ```

4. **Verificação**: logs JSON em `/dryrun/app/consumer`, métrica `ReportsWritten`
   (namespace `Dryrun`) e objetos `reports/<batchId>.json` no bucket de relatórios.

## CI

`.github/workflows/ci.yml`: ktlint + build/test + docker build; no `infra/`,
`terraform fmt -check`, `init -backend=false` e `validate`.

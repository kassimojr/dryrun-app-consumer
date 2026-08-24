provider "aws" {
  region = var.aws_region

  default_tags {
    tags = {
      Project   = "dryrun"
      ManagedBy = "terraform"
      Repo      = "dryrun-app-consumer"
    }
  }
}

data "aws_caller_identity" "current" {}

locals {
  account_id     = data.aws_caller_identity.current.account_id
  reports_bucket = "dryrun-reports-${local.account_id}"
  # transactions.processed: recursos de tópico e grupo de consumo no padrão MSK IAM
  msk_cluster_name = split("/", var.msk_cluster_arn)[1]
  msk_cluster_uuid = split("/", var.msk_cluster_arn)[2]
}

# Repositório ECR da imagem do consumer
resource "aws_ecr_repository" "consumer" {
  name                 = "dryrun-consumer"
  image_tag_mutability = "IMMUTABLE"

  image_scanning_configuration {
    scan_on_push = true
  }
}

# Role IRSA assumida pelo service account consumer (ns dryrun)
data "aws_iam_policy_document" "assume_role" {
  statement {
    actions = ["sts:AssumeRoleWithWebIdentity"]

    principals {
      type        = "Federated"
      identifiers = [var.eks_oidc_provider_arn]
    }

    condition {
      test     = "StringEquals"
      variable = "${var.eks_oidc_provider_url}:sub"
      values   = ["system:serviceaccount:${var.kubernetes_namespace}:${var.service_account_name}"]
    }

    condition {
      test     = "StringEquals"
      variable = "${var.eks_oidc_provider_url}:aud"
      values   = ["sts.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "consumer" {
  name               = "dryrun-consumer"
  assume_role_policy = data.aws_iam_policy_document.assume_role.json
}

data "aws_iam_policy_document" "consumer" {
  # Leitura MSK (SASL/IAM) no tópico transactions.processed
  statement {
    sid = "MskConnect"
    actions = [
      "kafka-cluster:Connect",
    ]
    resources = [var.msk_cluster_arn]
  }

  statement {
    sid = "MskReadTopic"
    actions = [
      "kafka-cluster:DescribeTopic",
      "kafka-cluster:ReadData",
    ]
    resources = [
      "arn:aws:kafka:${var.aws_region}:${local.account_id}:topic/${local.msk_cluster_name}/${local.msk_cluster_uuid}/transactions.processed",
    ]
  }

  statement {
    sid = "MskConsumerGroup"
    actions = [
      "kafka-cluster:AlterGroup",
      "kafka-cluster:DescribeGroup",
    ]
    resources = [
      "arn:aws:kafka:${var.aws_region}:${local.account_id}:group/${local.msk_cluster_name}/${local.msk_cluster_uuid}/*",
    ]
  }

  # Escrita dos relatórios consolidados
  statement {
    sid       = "S3PutReports"
    actions   = ["s3:PutObject"]
    resources = ["arn:aws:s3:::${local.reports_bucket}/reports/*"]
  }

  # Logs estruturados + métricas EMF
  statement {
    sid = "CloudWatchLogs"
    actions = [
      "logs:CreateLogStream",
      "logs:PutLogEvents",
      "logs:DescribeLogStreams",
    ]
    resources = ["arn:aws:logs:${var.aws_region}:${local.account_id}:log-group:/dryrun/app/consumer:*"]
  }

  statement {
    sid       = "CloudWatchMetrics"
    actions   = ["cloudwatch:PutMetricData"]
    resources = ["*"]

    condition {
      test     = "StringEquals"
      variable = "cloudwatch:namespace"
      values   = ["Dryrun"]
    }
  }
}

resource "aws_iam_role_policy" "consumer" {
  name   = "dryrun-consumer"
  role   = aws_iam_role.consumer.id
  policy = data.aws_iam_policy_document.consumer.json
}

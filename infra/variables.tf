variable "aws_region" {
  description = "Região AWS"
  type        = string
  default     = "us-east-1"
}

variable "eks_oidc_provider_arn" {
  description = "ARN do OIDC provider do cluster EKS (output do dryrun-infra-eks)"
  type        = string
}

variable "eks_oidc_provider_url" {
  description = "URL do OIDC provider do cluster EKS, sem https:// (output do dryrun-infra-eks)"
  type        = string
}

variable "msk_cluster_arn" {
  description = "ARN do cluster MSK (output do dryrun-infra-msk)"
  type        = string
}

variable "kubernetes_namespace" {
  description = "Namespace Kubernetes da aplicação"
  type        = string
  default     = "dryrun"
}

variable "service_account_name" {
  description = "Nome do service account do consumer"
  type        = string
  default     = "consumer"
}

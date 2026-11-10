# Terraform — Configuracion principal
# RNF-S01 a RNF-S11: seguridad de la plataforma
# Principio 3: infraestructura como codigo

terraform {
  required_version = ">= 1.6.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
  backend "s3" {
    # Bucket creado manualmente (unico recurso fuera de Terraform)
    # aws s3 mb s3://terraform-state-{account_id}-eu-west-1
    bucket         = "terraform-state-${var.account_id}-eu-west-1"
    key            = "data-platform-lineage/${var.environment}/terraform.tfstate"
    region         = "eu-west-1"
    dynamodb_table = "terraform-state-lock"
    encrypt        = true
  }
}

provider "aws" {
  region = var.aws_region
  default_tags {
    tags = {
      Project     = "data-platform-lineage"
      Environment = var.environment
      ManagedBy   = "terraform"
      Repository  = "data-platform-lineage"
    }
  }
}

variable "aws_region"   { default = "eu-west-1" }
variable "account_id"   { description = "AWS Account ID" }
variable "environment"  { description = "dev | pre | prod" }
variable "vpc_cidr"     { default = "10.0.0.0/16" }

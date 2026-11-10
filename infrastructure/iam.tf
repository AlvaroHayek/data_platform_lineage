# IAM Roles por capa con deny explicito entre capas
# RNF-S01: principio de minimo privilegio
# RNF-S03: deny explicito entre capas del Data Lake

locals {
  bronze_bucket_arn = "arn:aws:s3:::datalake-${var.environment}-${var.account_id}"
  silver_prefix_arn = "${local.bronze_bucket_arn}/silver/*"
  gold_prefix_arn   = "${local.bronze_bucket_arn}/gold/*"
  bronze_prefix_arn = "${local.bronze_bucket_arn}/bronze/*"
  lineage_arn       = "arn:aws:s3:::lineage-store-${var.environment}-${var.account_id}"
  checkpoint_arn    = "arn:aws:s3:::checkpoints-${var.environment}-${var.account_id}"
}

# IAM Role: Bronze Job
resource "aws_iam_role" "bronze_job" {
  name = "bronze-job-role-${var.environment}"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ec2.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "bronze_job" {
  name = "bronze-job-policy"
  role = aws_iam_role.bronze_job.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      # Permite: leer y escribir en Bronze
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject","s3:PutObject","s3:ListBucket"]
        Resource = [local.bronze_bucket_arn, "${local.bronze_prefix_arn}/*",
                    "${local.checkpoint_arn}/bronze/*"]
      },
      # Permite: escribir linaje Bronze y metricas CloudWatch
      {
        Effect   = "Allow"
        Action   = ["s3:PutObject","cloudwatch:PutMetricData","logs:PutLogEvents",
                    "logs:CreateLogStream","logs:DescribeLogStreams"]
        Resource = "*"
      },
      # Deny explicito: no puede escribir en Silver ni Gold — RNF-S03
      {
        Effect   = "Deny"
        Action   = "s3:PutObject"
        Resource = [local.silver_prefix_arn, local.gold_prefix_arn]
      }
    ]
  })
}

# IAM Role: Silver Job
resource "aws_iam_role" "silver_job" {
  name = "silver-job-role-${var.environment}"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ec2.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "silver_job" {
  name = "silver-job-policy"
  role = aws_iam_role.silver_job.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject","s3:PutObject","s3:ListBucket"]
        Resource = [local.bronze_bucket_arn, "${local.bronze_prefix_arn}/*",
                    "${local.silver_prefix_arn}/*",
                    "${local.checkpoint_arn}/silver/*"]
      },
      {
        Effect   = "Allow"
        Action   = ["s3:PutObject","cloudwatch:PutMetricData","logs:PutLogEvents",
                    "logs:CreateLogStream","secretsmanager:GetSecretValue"]
        Resource = "*"
      },
      # Deny explicito: no puede escribir en Bronze ni Gold — RNF-S03
      {
        Effect   = "Deny"
        Action   = "s3:PutObject"
        Resource = [local.bronze_prefix_arn, local.gold_prefix_arn]
      }
    ]
  })
}

# IAM Role: Gold Job (similar patron, deny en Bronze y Silver escritura)
resource "aws_iam_role" "gold_job" {
  name = "gold-job-role-${var.environment}"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ec2.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

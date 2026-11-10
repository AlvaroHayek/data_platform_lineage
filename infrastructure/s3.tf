# S3 Buckets — Data Lake, Lineage Store, Checkpoints
# SRS-NF-S04: cifrado SSE-S3 (AES-256) en todos los buckets
# SRS-NF-S05: TLS 1.2+ obligatorio en todas las peticiones

locals {
  buckets = {
    datalake       = "datalake-${var.environment}-${var.account_id}"
    lineage_store  = "lineage-store-${var.environment}-${var.account_id}"
    checkpoints    = "checkpoints-${var.environment}-${var.account_id}"
    cloudtrail     = "cloudtrail-${var.environment}-${var.account_id}"
    athena_results = "athena-results-${var.environment}-${var.account_id}"
  }
}

resource "aws_s3_bucket" "buckets" {
  for_each = local.buckets
  bucket   = each.value
}

# SSE-S3 (AES-256) en todos los buckets — SRS-NF-S04
resource "aws_s3_bucket_server_side_encryption_configuration" "buckets" {
  for_each = local.buckets
  bucket   = aws_s3_bucket.buckets[each.key].id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

# Versionado en checkpoints y lineage store
resource "aws_s3_bucket_versioning" "versioned" {
  for_each = toset(["checkpoints", "lineage_store"])
  bucket   = aws_s3_bucket.buckets[each.key].id
  versioning_configuration { status = "Enabled" }
}

# Bloqueo de acceso publico en todos los buckets — SRS-NF-S02
resource "aws_s3_bucket_public_access_block" "buckets" {
  for_each                = local.buckets
  bucket                  = aws_s3_bucket.buckets[each.key].id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# Politica: deny sin cifrado y deny sin TLS — SRS-NF-S04, SRS-NF-S05
resource "aws_s3_bucket_policy" "enforce_security" {
  for_each = local.buckets
  bucket   = aws_s3_bucket.buckets[each.key].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid       = "DenyUnencryptedObjectUploads"
        Effect    = "Deny"
        Principal = "*"
        Action    = "s3:PutObject"
        Resource  = "${aws_s3_bucket.buckets[each.key].arn}/*"
        Condition = {
          StringNotEquals = {
            "s3:x-amz-server-side-encryption" = "AES256"
          }
        }
      },
      {
        Sid       = "DenyNonTLSAccess"
        Effect    = "Deny"
        Principal = "*"
        Action    = "s3:*"
        Resource  = [
          aws_s3_bucket.buckets[each.key].arn,
          "${aws_s3_bucket.buckets[each.key].arn}/*"
        ]
        Condition = {
          Bool = { "aws:SecureTransport" = "false" }
        }
      }
    ]
  })
}

# Lifecycle: Bronze -> Glacier Instant Retrieval a los 90 dias
resource "aws_s3_bucket_lifecycle_configuration" "datalake" {
  bucket = aws_s3_bucket.buckets["datalake"].id
  rule {
    id     = "bronze-to-glacier"
    status = "Enabled"
    filter { prefix = "bronze/" }
    transition {
      days          = 90
      storage_class = "GLACIER_IR"
    }
  }
  rule {
    id     = "lineage-retention"
    status = "Enabled"
    filter { prefix = "" }
    expiration { days = 365 }
  }
}

output "bucket" {
  value = local.bucket
}

output "postgres_address" {
  value = one(aws_db_instance.meta[*].address)
}

output "bootstrap_secret_arn" {
  value = aws_secretsmanager_secret.bootstrap.arn
}

output "wal_volumes" {
  value = {
    for key, volume in aws_ebs_volume.wal : key => {
      id   = volume.id
      zone = volume.availability_zone
    }
  }
}

output "settings" {
  value = {
    PICO_STORAGE = "-2@s3://${local.bucket}?region=${var.region}"
    AWS_REGION   = var.region
  }
}

output "secrets" {
  value = {
    PICO_META_URL             = aws_secretsmanager_secret_version.postgres.secret_arn
    PICO_AUTH_BOOTSTRAP_TOKEN = aws_secretsmanager_secret_version.bootstrap.secret_arn
  }
}

output "policies" {
  value = {
    write = {
      s3 = data.aws_iam_policy_document.bucket.json
    }
    secrets = {
      secrets = data.aws_iam_policy_document.secrets.json
    }
    bootstrap = {
      bootstrap = data.aws_iam_policy_document.bootstrap.json
    }
  }
}

locals {
  create_bucket = var.bucket == null

  bucket     = local.create_bucket ? aws_s3_bucket.data[0].bucket : var.bucket
  bucket_arn = "arn:aws:s3:::${local.bucket}"

  postgres_url = var.create_postgres ? join("", [
    "postgres://${aws_db_instance.postgres[0].username}:${random_password.postgres[0].result}",
    "@${aws_db_instance.postgres[0].address}:5432/${aws_db_instance.postgres[0].db_name}",
  ]) : var.postgres_url
}

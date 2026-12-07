resource "random_password" "postgres" {
  count = var.create_postgres ? 1 : 0

  length  = 32
  special = false
}

resource "aws_db_subnet_group" "postgres" {
  count = var.create_postgres ? 1 : 0

  name       = "${var.project}-postgres"
  subnet_ids = var.private_subnet_ids

  tags = {
    Name = "${var.project}-postgres"
  }
}

resource "aws_db_parameter_group" "postgres" {
  count = var.create_postgres ? 1 : 0

  name   = "${var.project}-postgres16"
  family = "postgres16"

  parameter {
    name  = "rds.force_ssl"
    value = "0"
  }

  tags = {
    Name = "${var.project}-postgres"
  }
}

resource "aws_db_instance" "postgres" {
  count = var.create_postgres ? 1 : 0

  identifier     = "${var.project}-postgres"
  engine         = "postgres"
  engine_version = "16"

  parameter_group_name = aws_db_parameter_group.postgres[0].name

  instance_class        = var.postgres_instance_class
  allocated_storage     = 20
  max_allocated_storage = 100
  storage_type          = "gp3"
  storage_encrypted     = true

  db_name  = "picomq"
  username = "picomq"
  password = random_password.postgres[0].result

  db_subnet_group_name   = aws_db_subnet_group.postgres[0].name
  vpc_security_group_ids = [var.postgres_security_group]
  publicly_accessible    = false
  multi_az               = var.postgres_multi_az

  backup_retention_period   = 7
  deletion_protection       = !var.force_destroy
  skip_final_snapshot       = var.force_destroy
  final_snapshot_identifier = var.force_destroy ? null : "${var.project}-postgres-final"

  apply_immediately = true

  tags = {
    Name = "${var.project}-postgres"
  }
}

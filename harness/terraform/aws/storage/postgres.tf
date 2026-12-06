resource "random_password" "postgres" {
  count = var.create_postgres ? 1 : 0

  length  = 32
  special = false
}

resource "aws_db_subnet_group" "meta" {
  count = var.create_postgres ? 1 : 0

  name       = "${var.project}-meta"
  subnet_ids = var.private_subnet_ids

  tags = {
    Name = "${var.project}-meta"
  }
}

resource "aws_db_parameter_group" "meta" {
  count = var.create_postgres ? 1 : 0

  name   = "${var.project}-meta-pg16"
  family = "postgres16"

  parameter {
    name  = "rds.force_ssl"
    value = "0"
  }

  tags = {
    Name = "${var.project}-meta"
  }
}

resource "aws_db_instance" "meta" {
  count = var.create_postgres ? 1 : 0

  identifier     = "${var.project}-meta"
  engine         = "postgres"
  engine_version = "16"

  parameter_group_name = aws_db_parameter_group.meta[0].name

  instance_class        = var.db_instance_class
  allocated_storage     = 20
  max_allocated_storage = 100
  storage_type          = "gp3"
  storage_encrypted     = true

  db_name  = "picomq"
  username = "picomq"
  password = random_password.postgres[0].result

  db_subnet_group_name   = aws_db_subnet_group.meta[0].name
  vpc_security_group_ids = [var.postgres_security_group]
  publicly_accessible    = false
  multi_az               = var.db_multi_az

  backup_retention_period   = 7
  deletion_protection       = !var.force_destroy
  skip_final_snapshot       = var.force_destroy
  final_snapshot_identifier = var.force_destroy ? null : "${var.project}-meta-final"

  apply_immediately = true

  tags = {
    Name = "${var.project}-meta"
  }
}

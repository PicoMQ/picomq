data "aws_vpc" "selected" {
  id = local.vpc_id
}

resource "aws_security_group" "http" {
  name_prefix = "${var.project}-http-"
  description = "Internal load balancer for PicoMQ HTTP traffic"
  vpc_id      = local.vpc_id

  ingress {
    description = "HTTP from allowed networks"
    from_port   = 80
    to_port     = 80
    protocol    = "tcp"
    cidr_blocks = local.allowed_cidrs
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = {
    Name = "${var.project}-http"
  }

  lifecycle {
    create_before_destroy = true
  }
}

resource "aws_security_group" "kafka" {
  name_prefix = "${var.project}-kafka-"
  description = "Internal load balancer for PicoMQ Kafka traffic"
  vpc_id      = local.vpc_id

  ingress {
    description = "Kafka from allowed networks"
    from_port   = local.ports.kafka
    to_port     = local.ports.kafka + var.node_count - 1
    protocol    = "tcp"
    cidr_blocks = local.allowed_cidrs
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = {
    Name = "${var.project}-kafka"
  }

  lifecycle {
    create_before_destroy = true
  }
}

resource "aws_security_group" "node" {
  name_prefix = "${var.project}-node-"
  description = "PicoMQ nodes"
  vpc_id      = local.vpc_id

  ingress {
    description     = "HTTP from the load balancer"
    from_port       = local.ports.http
    to_port         = local.ports.http
    protocol        = "tcp"
    security_groups = [aws_security_group.http.id]
  }

  ingress {
    description     = "Admin health checks from the load balancer"
    from_port       = local.ports.admin
    to_port         = local.ports.admin
    protocol        = "tcp"
    security_groups = [aws_security_group.http.id]
  }

  ingress {
    description = "Admin from allowed networks"
    from_port   = local.ports.admin
    to_port     = local.ports.admin
    protocol    = "tcp"
    cidr_blocks = local.allowed_cidrs
  }

  ingress {
    description     = "Kafka from the load balancer"
    from_port       = local.ports.kafka
    to_port         = local.ports.kafka
    protocol        = "tcp"
    security_groups = [aws_security_group.kafka.id]
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = {
    Name = "${var.project}-node"
  }

  lifecycle {
    create_before_destroy = true
  }
}

resource "aws_security_group" "postgres" {
  count = var.create_postgres ? 1 : 0

  name_prefix = "${var.project}-postgres-"
  description = "PicoMQ metadata Postgres"
  vpc_id      = local.vpc_id

  ingress {
    description     = "Postgres from nodes"
    from_port       = 5432
    to_port         = 5432
    protocol        = "tcp"
    security_groups = [aws_security_group.node.id]
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = {
    Name = "${var.project}-postgres"
  }

  lifecycle {
    create_before_destroy = true
  }
}

resource "aws_security_group" "client" {
  count = var.create_client ? 1 : 0

  name_prefix = "${var.project}-client-"
  description = "PicoMQ client instance"
  vpc_id      = local.vpc_id

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = {
    Name = "${var.project}-client"
  }

  lifecycle {
    create_before_destroy = true
  }
}

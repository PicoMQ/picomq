variable "project" {
  type    = string
  default = "picomq"
}

variable "region" {
  type    = string
  default = "us-east-1"
}

variable "vpc_id" {
  type    = string
  default = null
}

variable "private_subnet_ids" {
  type    = list(string)
  default = []

  validation {
    condition = (
      (var.vpc_id == null && length(var.private_subnet_ids) == 0) ||
      (var.vpc_id != null && length(var.private_subnet_ids) >= 2)
    )
    error_message = "Omit private_subnet_ids when vpc_id is null. When vpc_id is set provide at least two private subnet ids."
  }
}

variable "create_s3_endpoint" {
  type    = bool
  default = false
}

variable "allowed_cidrs" {
  type    = list(string)
  default = []
}

variable "domain" {
  type    = string
  default = "picomq.internal"
}

variable "image" {
  type    = string
  default = "ghcr.io/picomq/picomq:latest"
}

variable "create_repository" {
  type    = bool
  default = false
}

variable "node_count" {
  type    = number
  default = 1

  validation {
    condition     = var.node_count >= 1
    error_message = "node_count must be at least 1."
  }
}

variable "launch_type" {
  type    = string
  default = "FARGATE"

  validation {
    condition     = contains(["FARGATE", "EC2"], var.launch_type)
    error_message = "launch_type must be FARGATE or EC2."
  }
}

variable "cpu_architecture" {
  type    = string
  default = "X86_64"

  validation {
    condition     = contains(["ARM64", "X86_64"], var.cpu_architecture)
    error_message = "cpu_architecture must be ARM64 or X86_64."
  }
}

variable "task_cpu" {
  type    = number
  default = 512
}

variable "task_memory" {
  type    = number
  default = 1024
}

variable "instance_type" {
  type    = string
  default = "m7i.large"
}

variable "wal" {
  type    = string
  default = "object"

  validation {
    condition     = contains(["object", "disk"], var.wal)
    error_message = "wal must be object or disk."
  }

  validation {
    condition     = var.wal == "object" || var.launch_type == "EC2"
    error_message = "A disk WAL needs launch_type EC2. Fargate tasks cannot attach a volume as a device."
  }
}

variable "wal_volume_type" {
  type    = string
  default = "gp3"

  validation {
    condition     = contains(["gp3", "io2"], var.wal_volume_type)
    error_message = "wal_volume_type must be gp3 or io2."
  }
}

variable "wal_volume_size" {
  type    = number
  default = 20
}

variable "wal_volume_iops" {
  type    = number
  default = 3000
}

variable "postgres_url" {
  type      = string
  default   = null
  sensitive = true
}

variable "postgres_instance_class" {
  type    = string
  default = "db.t4g.micro"
}

variable "postgres_multi_az" {
  type    = bool
  default = true
}

variable "bucket" {
  type    = string
  default = null
}

variable "bootstrap_token" {
  type      = string
  default   = null
  sensitive = true
}

variable "settings" {
  type    = map(string)
  default = {}
}

variable "create_client" {
  type    = bool
  default = false
}

variable "client_instance_type" {
  type    = string
  default = "t3.small"
}

variable "force_destroy" {
  type    = bool
  default = false
}

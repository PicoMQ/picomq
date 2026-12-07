variable "project" {
  type = string
}

variable "region" {
  type = string
}

variable "create_postgres" {
  type = bool
}

variable "postgres_url" {
  type      = string
  sensitive = true
}

variable "postgres_instance_class" {
  type = string
}

variable "postgres_multi_az" {
  type = bool
}

variable "bucket" {
  type = string
}

variable "bootstrap_token" {
  type      = string
  sensitive = true
}

variable "create_wal_volumes" {
  type = bool
}

variable "wal_volume_type" {
  type = string
}

variable "wal_volume_size" {
  type = number
}

variable "wal_volume_iops" {
  type = number
}

variable "force_destroy" {
  type = bool
}

variable "nodes" {
  type = map(object({
    zone = string
  }))
}

variable "private_subnet_ids" {
  type = list(string)
}

variable "postgres_security_group" {
  type = string
}

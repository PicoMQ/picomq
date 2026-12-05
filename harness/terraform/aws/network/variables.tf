variable "project" {
  type = string
}

variable "region" {
  type = string
}

variable "vpc_id" {
  type = string
}

variable "private_subnet_ids" {
  type = list(string)
}

variable "created_subnet_count" {
  type = number
}

variable "create_s3_endpoint" {
  type = bool
}

variable "allowed_cidrs" {
  type = list(string)
}

variable "domain" {
  type = string
}

variable "node_count" {
  type = number
}

variable "zone_count" {
  type = number
}

variable "create_postgres" {
  type = bool
}

variable "create_client" {
  type = bool
}

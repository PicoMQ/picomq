variable "project" {
  type = string
}

variable "region" {
  type = string
}

variable "create_client" {
  type = bool
}

variable "client_instance_type" {
  type = string
}

variable "image" {
  type = string
}

variable "ecr" {
  type = object({
    registry = string
    region   = string
  })
}

variable "endpoint" {
  type = string
}

variable "admin_endpoint" {
  type = string
}

variable "bootstrap_secret_arn" {
  type = string
}

variable "private_subnet_ids" {
  type = list(string)
}

variable "client_security_group" {
  type = string
}

variable "client_policies" {
  type = map(string)
}

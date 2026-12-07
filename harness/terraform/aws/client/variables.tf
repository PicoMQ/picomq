variable "project" {
  type = string
}

variable "region" {
  type = string
}

variable "create" {
  type = bool
}

variable "instance_type" {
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

variable "security_group" {
  type = string
}

variable "policies" {
  type = map(string)
}

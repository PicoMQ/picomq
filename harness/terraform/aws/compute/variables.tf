variable "project" {
  type = string
}

variable "region" {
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

variable "create_repository" {
  type = bool
}

variable "fargate" {
  type = bool
}

variable "cpu_architecture" {
  type = string
}

variable "task_cpu" {
  type = number
}

variable "task_memory" {
  type = number
}

variable "instance_type" {
  type = string
}

variable "force_destroy" {
  type = bool
}

variable "nodes" {
  type = map(object({
    id              = number
    endpoint        = string
    admin_name      = string
    admin_host      = string
    admin_endpoint  = string
    kafka_advertise = string
    subnet_id       = string
  }))
}

variable "vpc_id" {
  type = string
}

variable "zone_id" {
  type = string
}

variable "admin_domain" {
  type = string
}

variable "ports" {
  type = map(number)
}

variable "node_security_group" {
  type = string
}

variable "node_target_group_arns" {
  type = map(string)
}

variable "kafka_target_group_arns" {
  type = map(string)
}

variable "wal_volume_ids" {
  type = map(string)
}

variable "settings" {
  type = map(string)
}

variable "secrets" {
  type = map(string)
}

variable "execution_policies" {
  type = map(string)
}

variable "task_policies" {
  type = map(string)
}

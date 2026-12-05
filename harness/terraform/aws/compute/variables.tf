variable "project" {
  type = string
}

variable "region" {
  type = string
}

variable "image" {
  type = string
}

variable "ecr_registry" {
  type = string
}

variable "create_repository" {
  type = bool
}

variable "launch_type" {
  type = string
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
    host            = string
    kafka_advertise = string
    subnet_id       = string
    zone            = string
  }))
}

variable "ports" {
  type = map(number)
}

variable "routing" {
  type = string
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

variable "wal_volumes" {
  type = map(object({
    id   = string
    zone = string
  }))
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

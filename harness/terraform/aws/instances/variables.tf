variable "name" {
  type = string
}

variable "region" {
  type = string
}

variable "instance_type" {
  type = string
}

variable "security_group" {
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

variable "policies" {
  type = map(string)
}

variable "instances" {
  type = map(object({
    name      = string
    subnet_id = string
    user_data = string
  }))
}

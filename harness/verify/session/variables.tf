variable "region" {
  type    = string
  default = "us-east-1"
}

variable "node_image" {
  type = string
}

variable "checks_image" {
  type = string
}

variable "wal" {
  type    = string
  default = "disk"

  validation {
    condition     = contains(["disk", "object"], var.wal)
    error_message = "wal must be disk or object."
  }
}

variable "lifetime" {
  type    = number
  default = 180

  validation {
    condition     = var.lifetime >= 30 && var.lifetime <= 240
    error_message = "lifetime is the tester's minutes before it terminates itself, from 30 to 240."
  }
}

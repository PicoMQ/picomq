output "client_instance_id" {
  value = one(aws_instance.client[*].id)
}

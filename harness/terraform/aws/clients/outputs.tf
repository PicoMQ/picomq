output "client_instance_id" {
  value = one(values(module.instances.ids))
}

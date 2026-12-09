output "tester" {
  value = aws_instance.tester.id
}

output "bucket" {
  value = module.harness.bucket
}

output "glue_log_group_prefix" {
  description = "The prefix every Glue job passes as --custom-logGroup-prefix. Read from the log groups, so a job is created only after both exist."
  value       = trimsuffix(aws_cloudwatch_log_group.glue["output"].name, "/output")
}

output "run_record_log_group" {
  description = "The log group Glue writes each job's printed output to, run records included."
  value       = aws_cloudwatch_log_group.glue["output"].name
}

# modules/load/outputs.tf

output "database_logins" {
  description = "The database users this environment's loads log in as, as rds-db:connect resources, for the load role's policy (modules/iam). Empty without a destination entry for this environment."
  value = sort(distinct([
    for server in values(local.servers) :
    "arn:aws:rds-db:${data.aws_region.current.name}:${data.aws_caller_identity.current.account_id}:dbuser:${var.clusters[server.cluster].resource_id}/${server.user}"
    if contains(keys(var.clusters), server.cluster)
  ]))
}

output "bucket_arns" {
  description = "The buckets holding the loaded outputs, which the load role lists (modules/iam). Empty without loads."
  value       = sort(distinct([for load in values(local.loads) : "arn:aws:s3:::${var.bucket_names[load.layer]}"]))
}

output "read_object_arns" {
  description = "The S3 objects the loads read, for the load role's policy (modules/iam): each loaded output's folder, with the folder marker Glue writes beside it, as the extract role reads its own. Empty without loads."
  value = sort(distinct(flatten([
    for load in values(local.loads) : [
      "arn:aws:s3:::${var.bucket_names[load.layer]}/${load.dataset}/*",
      "arn:aws:s3:::${var.bucket_names[load.layer]}/${load.dataset}_$folder$",
    ]
  ])))
}

# Glue writes a marker object, <folder>_$folder$, next to a folder it writes into for the first
# time, as it does beside the extracts' _extract_state/.
output "state_object_arns" {
  description = "The watermark files the loads read, write and delete, with their folder markers, for the load role's policy (modules/iam). Empty without loads."
  value = sort(distinct(flatten([
    for load in values(local.loads) : [
      "arn:aws:s3:::${var.bucket_names[load.layer]}/_load_state/*",
      "arn:aws:s3:::${var.bucket_names[load.layer]}/_load_state_$folder$",
    ]
  ])))
}

# A load exists only where its server has an entry for the environment, while
# engineering-automation writes every load's alarms into the alerting module's maps; the
# alerting module keeps the alarms of the loads listed here only.
output "load_jobs" {
  description = "This environment's loads, as the alerting module keys their alarms: load-<contract>. Empty without loads."
  value       = sort([for name in keys(local.loads) : "load-${name}"])
}

output "jobs" {
  description = "This environment's loads keyed by the ETL job whose output each loads: the load's full Glue job name, its contract and the dataset, which names its watermark file. Empty without loads."
  value = {
    for name, load in local.loads : load.job => {
      glue_job_name = aws_glue_job.load[name].name
      contract      = name
      dataset       = load.dataset
    }
  }
}

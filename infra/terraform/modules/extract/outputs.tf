# modules/extract/outputs.tf

output "database_logins" {
  description = "The database users this environment's extracts log in as, as rds-db:connect resources, for the extract role's policy (modules/iam). Empty without extracts."
  value = sort(distinct([
    for server in values(local.servers) :
    "arn:aws:rds-db:${data.aws_region.current.name}:${data.aws_caller_identity.current.account_id}:dbuser:${data.aws_rds_cluster.source[server.cluster].cluster_resource_id}/${server.user}"
  ]))
}

# Glue writes a marker object, <folder>_$folder$, next to a folder it writes into for the first
# time: prod's preprocessed and processed buckets hold one per dataset, at the bucket's top level.
output "object_arns" {
  description = "The S3 objects the extracts read, write and delete, for the extract role's policy (modules/iam): each dataset's folder and the watermark files, with their folder markers. Empty without extracts."
  value = sort(distinct(flatten([
    for extract in values(local.extracts) : [
      "arn:aws:s3:::${var.bucket_names[extract.layer]}/${extract.dataset}/*",
      "arn:aws:s3:::${var.bucket_names[extract.layer]}/${extract.dataset}_$folder$",
      "arn:aws:s3:::${var.bucket_names[extract.layer]}/_extract_state/*",
      "arn:aws:s3:::${var.bucket_names[extract.layer]}/_extract_state_$folder$",
    ]
  ])))
}

# An extract exists only where its server has an entry for the environment, while
# engineering-automation writes every extract's alarms into the alerting module's maps; the
# alerting module keeps the alarms of the extracts listed here only.
output "extract_jobs" {
  description = "This environment's extracts, as the alerting module keys their alarms: extract-<contract>. Empty without extracts."
  value       = sort([for name in keys(local.extracts) : "extract-${name}"])
}

# The loads into a cluster the extracts read use the extracts' connection and security group
# (modules/load), so nothing new is needed in the database's network.
output "clusters" {
  description = "This environment's clusters, by identifier: the extracts' Glue connection, the cluster's writer endpoint, port and resource id. Empty without extracts."
  value = {
    for cluster in local.clusters : cluster => {
      connection_name = aws_glue_connection.extract[cluster].name
      endpoint        = data.aws_rds_cluster.source[cluster].endpoint
      port            = data.aws_rds_cluster.source[cluster].port
      resource_id     = data.aws_rds_cluster.source[cluster].cluster_resource_id
    }
  }
}

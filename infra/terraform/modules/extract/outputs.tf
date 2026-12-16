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

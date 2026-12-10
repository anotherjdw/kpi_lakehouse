# outputs.tf -- the environment's role ARNs. main.tf writes them into GitHub itself: deploy and
# scripts into the environment's GitHub Environment, and in prod the plan role into the
# repository secret the pull request's plan reads.

output "plan_role_arn" {
  description = "ARN of the read-only Terraform plan role. In prod, Terraform writes it to the repository secret AWS_PLAN_ROLE_ARN; dev's is used by no CI job."
  value       = aws_iam_role.plan.arn
}

output "deploy_role_arn" {
  description = "ARN of the Terraform apply/deploy role. Terraform writes it to the environment's GitHub Environment secret AWS_DEPLOY_ROLE_ARN."
  value       = aws_iam_role.deploy.arn
}

output "scripts_role_arn" {
  description = "ARN of the scripts-upload role, which in dev also seeds and runs the dev run. Terraform writes it to the environment's GitHub Environment secret AWS_SCRIPTS_ROLE_ARN."
  value       = aws_iam_role.scripts.arn
}

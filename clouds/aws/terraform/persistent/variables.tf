variable "region" {
  description = "AWS region. Singapore: mature, has g4dn and Spot, and close to the uploader."
  type        = string
  default     = "ap-southeast-1"
}

variable "project" {
  description = "Prefix for resource names and the Project tag."
  type        = string
  default     = "vidpipe"
}

variable "images" {
  description = "Container images pushed to ECR, one repository each (same names as local/Dockerfile targets)."
  type        = set(string)
  default     = ["vidpipe-light", "vidpipe-media", "vidpipe-vision", "vidpipe-embed"]
}

variable "vpc_cidr" {
  description = "Address range of the VPC."
  type        = string
  default     = "10.20.0.0/16"
}

variable "az_count" {
  description = "Public subnets, one per availability zone. Two lets an Auto Scaling group pick where Spot capacity is."
  type        = number
  default     = 2
}

variable "alert_email" {
  description = "Email for the budget alerts. Empty: no budget is created."
  type        = string
  default     = ""
}

variable "monthly_budget_usd" {
  description = "Monthly cost budget. Alerts at 50% and 100% of actual cost, and 100% of forecast."
  type        = number
  default     = 20
}

variable "budget_project_only" {
  description = <<-EOT
    true: the budget counts only resources tagged Project=<project>. Needs the `Project` cost allocation
    tag activated once in Billing > Cost allocation tags (it appears there about a day after the first
    tagged resource exists); until then the budget sees $0 and never alerts. false: the whole account.
  EOT
  type        = bool
  default     = false
}

variable "force_destroy" {
  description = "Let `terraform destroy` delete a non-empty bucket and ECR repositories with images."
  type        = bool
  default     = false
}

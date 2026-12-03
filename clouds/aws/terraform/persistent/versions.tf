terraform {
  required_version = ">= 1.5"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }

  # State is local (gitignored), like the Databricks stack: one operator, one machine. An S3
  # backend would need a bucket that exists before this stack, which is the bucket this stack makes.
}

# Credentials come from the environment (AWS_PROFILE, loaded by `source clouds/use.sh aws`), never
# from a .tf file. Every resource gets the default tags, so the Cost Explorer can filter by project.
provider "aws" {
  region = var.region

  default_tags {
    tags = {
      Project   = var.project
      Stack     = "persistent"
      ManagedBy = "terraform"
    }
  }
}

# The notebooks in order, as one serverless job for one video. Tasks name no cluster, which is what
# selects serverless compute. Job parameters reach the notebooks as widget values.
# Created only when repo_path is set: the Git folder is made by hand in the workspace.

locals {
  notebooks = var.repo_path == "" ? "" : "${trimsuffix(var.repo_path, "/")}/clouds/databricks/notebooks"

  # task key => notebook and the tasks it waits for. Chunks and transcript run side by side.
  job_tasks = {
    keyframes  = { notebook = "01_extract_keyframes", after = [] }
    describe   = { notebook = "02_transcribe_and_describe", after = ["keyframes"] }
    chunks     = { notebook = "03_build_chunks", after = ["describe"] }
    transcript = { notebook = "04_build_transcript", after = ["describe"] }
    embed      = { notebook = "05_embed_chunks", after = ["chunks"] }
    marts      = { notebook = "08_build_marts", after = ["embed", "transcript"] }
  }
}

resource "databricks_job" "pipeline" {
  count = var.repo_path == "" ? 0 : 1

  name                = "vidpipe-pipeline"
  description         = "Keyframes to embeddings and marts for one video in the raw volume."
  max_concurrent_runs = 1 # quota, and two runs of one video would overwrite each other

  parameter {
    name    = "catalog"
    default = var.catalog_name
  }
  parameter {
    name    = "schema"
    default = databricks_schema.vidpipe.name
  }
  parameter {
    name    = "filename"
    default = "" # required at run time; notebook 01 stops when it is empty
  }
  parameter {
    name    = "diff_threshold"
    default = "8"
  }

  dynamic "task" {
    for_each = local.job_tasks
    content {
      task_key = task.key

      dynamic "depends_on" {
        for_each = task.value.after
        content {
          task_key = depends_on.value
        }
      }

      notebook_task {
        notebook_path = "${local.notebooks}/${task.value.notebook}"
        # A job parameter wins over a task parameter of the same name, so `device` is set per task only.
        base_parameters = task.key == "describe" ? { device = var.vision_device } : {}
      }
    }
  }
}

# Databricks

Terraform setup for an Azure Databricks workspace, plus practice notebooks. An Azure DevOps pipeline deploys everything.

## Project structure

| Folder | Contents |
| --- | --- |
| [`infrastructure/`](infrastructure) | Terraform that creates the Databricks workspace |
| [`workspace/`](workspace) | Terraform that deploys the notebooks and Python general-purpose compute. `render.py` generates `notebooks.generated.tf` from `templates/notebooks.tf.j2` |
| [`notebooks/`](notebooks) | Databricks notebooks (Python source format) |
| [`pipelines/`](pipelines) | Azure DevOps pipeline (`azure-pipelines.yml`) |

## Local checks

Run these from the repository root before you start the pipeline. They take seconds and catch most mistakes.

Install the tools once (Terraform is installed separately, for example `winget install Hashicorp.Terraform`):

```powershell
pip install jinja2 ruff yamllint databricks-sdk
```

### 1. Render the Terraform template

```powershell
python workspace\render.py
```

Lists the notebooks and writes `workspace\notebooks.generated.tf`. That file is git-ignored.

### 2. Validate Terraform

Run in each Terraform folder. `-backend=false` means no credentials are needed.

```powershell
terraform -chdir=workspace init -backend=false
terraform -chdir=workspace validate
terraform -chdir=infrastructure init -backend=false
terraform -chdir=infrastructure validate
```

### 3. Syntax check of the notebooks

```powershell
python -m py_compile notebooks\exercise.py notebooks\pjsk_practice_notebook.py
```

Prints nothing when the files are fine.

### 4. Lint the notebooks

```powershell
ruff check notebooks
```

`spark` and `display` are Databricks globals. Import them with `from databricks.sdk.runtime import display, spark` to avoid false `F821` warnings.

### 5. Lint the YAML

```powershell
yamllint -d "{extends: default, rules: {document-start: disable, line-length: disable, new-lines: disable}}" pipelines\azure-pipelines.yml
```

### 6. Review the notebooks with AI chat

The tools above only check Python and YAML. They can't see mistakes in the markdown cells, such as stray backticks or unclosed code blocks. Ask an AI chat to review the file, with the notebook open in the editor:

```text
Review <file>, a Databricks notebook, and tell me about any mistakes: errors,
things that would break when I run it, and anything that would display wrong
in Databricks (for example broken markdown, stray backticks, unclosed code
blocks, or unfenced code). List the problems with line numbers and suggested
fixes. Don't edit anything.
```

## Pipeline

[`pipelines/azure-pipelines.yml`](pipelines/azure-pipelines.yml) runs these stages in order:

1. **TerraformPlan** and **TerraformApply**: create the workspace (`infrastructure/`).
2. **NotebooksPlan** and **NotebooksApply**: render the template and deploy the notebooks (`workspace/`).

The workspace Terraform also creates a single-node Python cluster using an Azure
`Standard_D4ds_v5` VM (4 vCPUs, 16 GiB RAM). It is shared with workspace users and auto-terminates after 10 minutes
of inactivity. The cluster starts during deployment, so compute charges apply until it terminates;
attach it from the notebook's compute selector after deployment.

The notebooks go into the folder set by `notebook_folder` in [`workspace/terraform.tfvars`](workspace/terraform.tfvars). Terraform creates that folder first, because Databricks doesn't create missing parent folders.

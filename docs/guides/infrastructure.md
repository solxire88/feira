# Infrastructure (Terraform)

Code in `infrastructure/terraform/`. Modules: `gcs`, `bigquery`, `iam`.

## Resources

| Module | Creates |
|---|---|
| `gcs` | Raw bucket (versioned, uniform access, → NEARLINE after 90 days) and processed bucket (→ NEARLINE after 30 days). `force_destroy = false` |
| `bigquery` | One dataset per entry in `bq_datasets`: `raw_olist`, `stg_olist`, `int_olist`, `mart_olist`. Contents deleted on destroy only when `environment = dev` |
| `iam` | Bindings for three pre-existing service accounts |

`int_olist` and the processed bucket are provisioned but unused by current code.

## IAM matrix

| Service account | Grants |
|---|---|
| `sa-pipeline-dev` | `storage.objectAdmin` and `storage.legacyBucketReader` (to check the bucket) on raw bucket; `bigquery.dataEditor` on `raw_olist`; project `bigquery.jobUser` |
| `sa-dbt-dev` | `dataViewer` on `raw_olist`; `dataEditor` on stg/int/mart; project `jobUser`, `metadataViewer` |
| `sa-metabase-dev` | `dataViewer` on `mart_olist`; project `jobUser` |

Service accounts are read with `data` sources, so create them first with `GCP_PROJECT_ID=<project> ./ops/setup_gcp.sh`. It also enables the APIs and lets your user impersonate the pipeline account.

## Usage
```bash
cd infrastructure/terraform
terraform init
terraform plan  -var-file=environments/dev.tfvars
terraform apply -var-file=environments/dev.tfvars
```
The provider impersonates the pipeline service account, so your user needs `roles/iam.serviceAccountTokenCreator` on it.

**Before the first apply:** the pipeline account also needs the rights to create these resources (buckets, datasets and IAM bindings, and to read the other two service accounts). `setup_gcp.sh` does not grant them, so grant them yourself, for example `roles/storage.admin`, `roles/bigquery.admin`, `roles/resourcemanager.projectIamAdmin` and `roles/iam.serviceAccountViewer`. This has not been tried on a live project: only `terraform fmt` and `terraform validate` have been run.

## State
State is kept in a local file. A GCS backend block in `main.tf` is commented out; enable it and migrate the state to share it.

## Variables
`project_id`, `region` (default `asia-southeast1`), `environment`, `gcs_raw_bucket_name`, `gcs_processed_bucket_name`, `bq_datasets`.

## Outputs
Bucket URIs, dataset IDs, service account emails.

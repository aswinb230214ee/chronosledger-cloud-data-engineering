# Technical Decisions and Limitations



## 1. Data processing and reconciliation



1. **Separate pre-aggregation:** Items are summed by `order_id` and payments are summed by `order_id` before either aggregate is joined to orders. This avoids multiplication from many-to-many joins and prevents inflated financial totals.



2. **Natural-key deduplication:** Orders use `order_id`; items use (`order_id`, `order_item_id`); payments use (`order_id`, `payment_sequential`); customers use `customer_id`.



3. **Visible invalid records:** Invalid records are written to quarantine with an `error_reason` rather than silently discarded.



4. **Orphan visibility:** Valid payments with no matching order are represented in the reconciliation fact output. They are excluded from monthly order KPIs because they are not actual orders.



5. **Incremental reconciliation:** Delayed payments must be able to update previously pending orders. The cloud implementation uses transactional Iceberg `MERGE` operations for natural-key upserts and incremental status updates.



## 2. Local implementation limitations



The local pipeline deduplicates records and rewrites deterministic Parquet outputs. It is not a transactional, concurrent multi-writer storage engine.



A cloud implementation requires transactional merges or safe partition replacement, together with coordination and retry controls.



## 3. Intended AWS architecture



The AWS design separates file arrival, batch-completion coordination and ETL execution.



| Decision | Reason |

|---|---|

| S3 bronze landing zone | Durable, decoupled raw-file storage. |

| S3 -> SQS -> Lambda | Separates object arrival from ETL execution. SQS buffers events and supports dead-letter redrive. |

| Completion manifest | Prevents Glue from processing a batch before all expected CSV files have arrived. |

| DynamoDB batch registry | Tracks expected and received files and batch job state. On-demand capacity avoids pre-provisioning throughput. |

| AWS Glue 5.1 + Iceberg | Provides Spark-based ETL and transactional MERGE operations for idempotent natural-key upserts. |

| Glue Data Catalog | Provides table metadata for the Iceberg datasets. |

| Amazon Athena | Enables SQL analytics over catalogued datasets. |

| Terraform | Provides repeatable, reviewable infrastructure declarations. |

| SQS dead-letter queue | Retains messages that repeatedly fail processing for later investigation. |



### Storage and processing layout



- **Bronze:** Original uploaded CSV files are stored in S3.

- **Quarantine:** Invalid records are written separately with validation error reasons.

- **Silver:** Cleaned and deduplicated Iceberg tables are maintained through the Glue Data Catalog.

- **Gold:** Reconciliation and monthly KPI Iceberg tables are maintained through the Glue Data Catalog.

- **Athena:** Queries the catalogued datasets and analytical views.



The current Terraform and Glue design uses the S3 `warehouse/` location for Iceberg tables, rather than assuming that silver and gold are separate physical S3 prefixes.



### Batch completion



Individual S3 object notifications do not prove that an entire batch has arrived.



The event handler registers uploaded objects and checks the completion manifest against the expected filenames. The Glue job should start only after all expected files have been registered.



S3 notifications and SQS delivery can be duplicated or arrive out of order. The registry and job-start coordination therefore need idempotency and retry protection.



## 4. Analytics decisions



1. **Separate item and payment aggregations:** These are performed before reconciliation joins to prevent financial total multiplication.

2. **Payment-method breakdown:** An Athena view groups silver payment records by `payment_type`.

3. **Monthly state KPIs:** The KPI dataset is grouped by purchase year, purchase month and customer state.

4. **Partition pruning:** Queries filtering by purchase year and month can demonstrate reduced data scanning.

5. **Athena workgroup cutoff:** Terraform configures a per-query bytes-scanned cutoff. This is a query-level safeguard, not a guarantee of zero overall AWS charges.



## 5. Deployment status and limitations



- The AWS architecture is a proposed design until its resources are actually provisioned and tested.

- Terraform validation and planning do not prove that the AWS services have been deployed or that the full cloud workflow works.

- The selected Glue version and its supported runtime must be verified for the target AWS region before deployment.

- The S3 bronze lifecycle policy is configured in Terraform to expire objects after 30 days. Confirm that this retention period meets the project's data-retention requirements.

- Runtime testing is required for duplicate and out-of-order notifications, empty CSV inputs, Iceberg MERGE operations, delayed payment updates, quarantine handling and dead-letter queue behavior.

- Athena queries and analytical views can only run against tables that have actually been created and populated.

- The local pipeline and cloud implementation have different execution and storage guarantees. Local test success alone does not establish cloud deployment success.



**Cloud status:** AWS infrastructure is a target architecture only until resources have been deployed and tested. Do not describe AWS components as deployed without actual AWS console, CLI or query evidence.

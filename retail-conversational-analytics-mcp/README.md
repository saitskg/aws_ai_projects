# Retail Conversation on AWS

Ask questions about retail sales through ChatGPT, backed by an incremental AWS data pipeline, defined business metrics, and an authenticated MCP server.

AWS Glue maintains transaction facts and daily aggregates in Apache Iceberg tables on S3. Cube Core translates approved metric requests into Athena queries. The MCP application checks access, uses TypeSafe Jev to select an analytics workflow, and screens tool content with Amazon Bedrock Guardrails.

Follow [Setup and execution](SETUP_AND_EXECUTION.md) for the complete manual deployment, from resource creation through ChatGPT connection and evaluation. This README describes the architecture, source data, metrics, and application behavior.

## Architecture

![Retail Conversation architecture](docs/images/architecture.png)

1. **Prepare arrivals and upload to S3.** Preserve the real transaction values and arrange them into an initial load and two subsequent arrivals. A manifest marks each uploaded batch as complete.
2. **Process changes in Glue.** Validate records, separate rejected rows, merge valid transaction revisions, and identify affected business dates.
3. **Publish Iceberg aggregates in S3.** Recalculate affected dates and atomically replace those date partitions in `sales_daily`. Keep processing receipts and recovery plans in S3.
4. **Query with Athena.** Use the Glue Data Catalog to resolve the Iceberg table. Athena reads the published aggregate rather than raw CSV files.
5. **Define metrics in Cube.** Centralize calculations, date/country dimensions, and mandatory country filters.
6. **Execute through MCP.** Cognito authenticates the user through FastMCP's OAuth bridge. MCP enforces country access, validates arguments, screens input, asks Jev to select a workflow, calls Cube when figures are needed, and screens the result.
7. **Converse in ChatGPT.** Reach MCP through CloudFront and Caddy. Responses include the metric, period, filters, and source cutoff; follow-up questions become explicit tool arguments.
8. **Evaluate and observe.** Check incremental processing, numeric answers, routing, permissions, and full conversations. Review AWS and application logs in CloudWatch.

CloudFront provides the public `*.cloudfront.net` address and HTTPS certificate. Its default behavior disables caching and forwards authentication headers, cookies, and query strings. The deployment does not require a purchased domain or external DNS service. [AWS-provided CloudFront addresses](https://docs.aws.amazon.com/AmazonCloudFront/latest/DeveloperGuide/DownloadDistValuesGeneral.html)

EC2 hosts MCP, Cube, and Caddy. CloudFront reaches Caddy on HTTP port 80 through a private VPC-origin connection, restricted by the instance security group. The host's public address supports administrator SSH and outbound service calls. Source preparation runs on a workstation, arrivals are uploaded directly to S3, and deployed data processing runs in Glue. ChatGPT and TypeSafe are external services.

## Real source data

The project uses **UCI Online Retail**, a published dataset of **541,909 transaction lines** from a UK online retailer, covering **1 December 2010 through 9 December 2011**. It includes real invoice identifiers, stock codes, product descriptions, quantities, prices in GBP, anonymized customer identifiers, and countries. Examples include `WHITE HANGING HEART T-LIGHT HOLDER`, `REGENCY CAKESTAND 3 TIER`, and `JUMBO BAG RED RETROSPOT`.

The original historical dates and business values are preserved. Countries are available; cities, sales channels, customer names, and campaign attribution are not invented. The source does not identify an original sale for each cancellation, so cancellation value belongs to the cancellation document's date.

Run the preparation script from the repository root:

```bash
python data/prepare_data.py
```

It downloads the source if necessary, writes CSV arrival files and manifests, and records a source checksum in `data/profile.json`. Its few settings are constants at the top of the script.

| Arrival | Delivered rows | Contents |
|---|---:|---|
| `2011-12-07` | 535,287 | Initial history through 7 December, with 50 real November records withheld |
| `2011-12-08` | 5,040 | Next day's transactions plus 100 unchanged records replayed from the initial load |
| `2011-12-09` | 1,682 | Final day's transactions plus the 50 late November records |

Only the arrival grouping is constructed. Transaction amounts, descriptions, and invoice identifiers are not generated. `record_id` combines the original invoice number with its worksheet row, for example `536365:2`, because the source does not supply invoice-line numbers. Distinct worksheet rows remain distinct even when business values happen to be identical. Replayed source rows retain the same identity and revision.

The final validated dataset contains **539,391 unique transaction lines**. The other **2,518 source lines** fail the project's explicit sales-record rules; rejected records remain inspectable in S3. The additional 100 delivered rows are replays, not new transactions.

### Attribution and license

Chen, D. (2015). *Online Retail* [Dataset]. UCI Machine Learning Repository. [DOI: 10.24432/C5BW33](https://doi.org/10.24432/C5BW33). Distributed under [Creative Commons Attribution 4.0 International](https://creativecommons.org/licenses/by/4.0/). [Source and variable descriptions](https://archive.ics.uci.edu/dataset/352/online+retail).

Project adaptations: CSV serialization, source-row identifiers, revision metadata, constructed arrival timing, validation, and aggregate calculations. Preserve this attribution when sharing the source or derived datasets. The dataset license does not imply endorsement by its author.

## Incremental processing contract

`transactions` has one row per source record identity. Each arrival supplies a positive `record_version`. A larger revision replaces an existing record; an older revision or identical repeat cannot overwrite it. Two different payloads with the same identity and revision are rejected as a conflict. New correction batches preserve the identity and increment the revision.

`sales_daily` has one row per **business date × country**. A changed record causes its old and new dates to be recalculated from current facts. Other dates remain untouched. Replacing whole affected dates also removes aggregate groups that disappear after a correction.

The job saves affected dates before merging facts. It then commits the aggregate and records completion. A retry uses the saved dates, even if the fact table was already updated before the previous run failed. Run one writer at a time and keep delivered files and manifests immutable. The implementation handles inserts and revisions; source deletions and schema evolution require an explicit contract extension.

Iceberg provides atomic commits **per table**, not one transaction across both tables and S3 state. The MCP application checks a publication marker before and after queries and refuses results while an update is in progress or if the publication changes. A failure during publication can therefore pause conversational queries until the same batch is retried successfully. Athena readers outside MCP can see the last committed aggregate snapshot and are not protected by this application marker.

Cube caches are separated by the completed publication ID. An answer from a previous load is not reused for a new publication. `source_through` describes the historical business cutoff; `published_at` describes when the pipeline published it. Neither means real-time data.

## Business metrics

Amounts are rounded per invoice line to two decimal places using decimal arithmetic. Zero/negative prices, missing product descriptions, invalid invoice identifiers, and inconsistent cancellation signs are excluded from the sales model and quarantined. Missing customer identifiers are permitted.

| Metric | Meaning |
|---|---|
| Gross sales | Value of positive-quantity, positive-price sales lines, in GBP |
| Credit value | Absolute value of valid cancellation lines, in GBP |
| Net sales | Gross sales minus credit value |
| Orders | Distinct sales invoice count within each date and country |
| Credit notes | Distinct cancellation invoice count, not refunded-order count |
| Units sold / cancelled | Positive sale quantities / absolute cancellation quantities |
| Average order value | Total gross sales ÷ total orders |
| Credit value rate | Total credit value ÷ total gross sales, returned as a fraction |

Ratios are computed from totals, with `null` for a zero denominator. The independent reference builder verifies that each invoice belongs to a single date and country, which makes the stored invoice counts additive across the supported dimensions. Product-level analysis is intentionally outside the current aggregate's contract.

## Conversation and routing

The server exposes two tools:

| Tool | Purpose |
|---|---|
| `get_analytics_catalog` | Return available metrics, permitted countries, and the historical date range |
| `analyze_sales` | Execute a validated question with explicit metric, dates, and optional country/grouping |

Jev classifies the supplied question and resolved fields as `metric_query`, `period_comparison`, `metric_definition`, `needs_clarification`, or `unsupported_request`. The server chooses the corresponding handler. Low-confidence classifications request clarification. Definitions do not query Athena. Comparisons support totals across two periods, with an optional country filter.

Jev does not calculate revenue, generate SQL, grant permissions, or change ChatGPT's model. Its confidence is a routing signal, not a guarantee of correctness. The default threshold is a starting configuration to evaluate with `evals/routing_cases.json`.

Example questions:

- “What were Germany's net sales from 1 to 7 December 2011?”
- “Break that period down by country within my permitted countries.”
- “Compare Germany's net sales for that week with 24–30 November 2011.”
- “How is credit value calculated?”

Use explicit historical dates. ChatGPT resolves conversational context into tool arguments; the backend validates every call independently and reports the applied filters.

## Guardrails and access

Cognito authenticates the user through an OAuth bridge. The verified user identifier maps to allowed countries in a private operator-maintained file. Both MCP and Cube constrain queries to that set. Unknown users are denied.

Bedrock's independent `ApplyGuardrail` API screens input before it reaches Jev and screens dynamic results before they return to ChatGPT. This implementation blocks the whole request or result on an intervention, including a masking intervention. It never attempts to reinterpret masked JSON or silently alters financial values. API failures also stop the request.

The configured content checks target instruction-override attempts, requests to modify business records, and requests for individual customer transaction histories. The source contains anonymized customer identifiers but no email or phone fields; the published aggregate contains dates, countries, and metrics. The policy focuses on these supported analytics operations. Bedrock does not inspect the raw S3 files. Valid questions about invoices and cancellation totals remain within the permitted scope.

Application code limits queries to approved metrics, date/country dimensions, at most 93 inclusive days per period, and fewer than 100 returned rows. The application role can read only the aggregate, not raw transactions or customer identifiers. No business-data write tool is exposed. Bedrock content detection complements these controls; it does not replace them or verify arithmetic. ChatGPT's final prose remains outside the MCP screening boundary.

## Repository

```text
data/prepare_data.py             Real-source download and arrival preparation
glue/incremental_job.py          Managed job, receipts, recovery, and publication
glue/transforms.py               Commented Spark validation, merge, and aggregation
cube/                           Semantic metrics and country enforcement
mcp_app/                        Authentication, validation, routing, and tools
deploy/                         Container/proxy configuration and IAM policy templates
evals/                          Independent expected values and live evaluations
docs/images/architecture.png     Final architecture image
.env                            Application settings and service credentials
access.json                     Cognito user identifiers and permitted countries
requirements.txt                Application, data preparation, and evaluation packages
README.md                       Project and data contract
SETUP_AND_EXECUTION.md           Ordered manual deployment and operation guide
```

Downloaded data, generated arrivals, local environments, credentials, and evaluation reports are excluded from version control. OAuth state persists in a private Docker volume.

## Execution and evaluations

The [setup guide](SETUP_AND_EXECUTION.md) follows one deployment sequence: prepare and verify the data, configure the application services, launch EC2, create CloudFront, configure Cognito with the assigned hostname, install Docker, complete `.env` and `access.json`, copy the configured files to EC2, start the application, and connect ChatGPT. The first application build/start occurs after all required URLs and credentials are available. The guide includes the exact IAM, networking, OAuth, and Docker settings.

- The reference builder calculates expected values independently with pandas and decimal arithmetic.
- Live evaluations authenticate against the deployed MCP endpoint and compare returned figures against the published batch's reference values.
- A separate Jev evaluation reports label accuracy, confidence, latency, and a confusion matrix.
- Conversation review checks follow-ups, units, definitions, and unsupported claims in ChatGPT's final responses.

Use setup sections 6–8 to verify incremental loads, section 17 to review a conversation, and section 18 to run the evaluations. Section 19 covers daily processing, configuration changes, and recovery.

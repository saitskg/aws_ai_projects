# AWS AI & Data Engineering Portfolio

End-to-end cloud-native Generative AI, Agentic RAG, and Data Engineering architectures built on AWS.

## Projects

| Project | Core AWS & AI Stack | Description |
| :--- | :--- | :--- |
| [**AWS Complaint Intelligence Copilot**](./aws-complaint-intelligence-copilot) | Bedrock AgentCore, Nova Pro, OpenSearch Serverless, Glue, Athena, Streamlit | Hybrid vector + SQL conversational copilot with Cohere Rerank 3.5, bounded tool loops, and readiness gates. |
| [**Self-Healing Banking Data Pipeline**](./self-healing-banking-pipeline) | AWS Glue, Amazon Bedrock, Step Functions, S3, CloudFormation | Automated SCD Type 2 ETL pipeline enforcing JSON data contracts with Bedrock-powered root-cause remediation. |
| [**Retail Conversational Analytics (MCP)**](./retail-conversational-analytics-mcp) | AWS Glue, S3, Cube Semantic Layer, MCP Server, Docker | Incremental retail ingestion paired with a Model Context Protocol (MCP) server and routing evaluation suite. |
| [**FreshRoute Delivery Lakehouse**](./freshroute-delivery-lakehouse) | Amazon EMR (PySpark), MWAA, CloudFormation, CodeBuild | Medallion lakehouse pipeline handling late-arriving telemetry with automated data quality gates and IaC. |
| [**CDC Ride Analytics Pipeline**](./cdc-ride-analytics-pipeline) | AWS DMS, Amazon Kinesis, EMR, Lambda, CloudFormation | Real-time change data capture (CDC) and streaming ride telemetry ingestion across Bronze/Silver/Gold layers. |
| [**Data Quality Incident Investigator**](./data-quality-incident-investigator) | Python, Generative AI Agents | Automated root-cause diagnostics correlating schema drift, null spikes, and pipeline execution logs. |

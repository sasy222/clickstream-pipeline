# Clickstream Data Pipeline with AWS (Serverless Architecture)

A fully serverless and scalable **clickstream data pipeline** built using **AWS services**. This pipeline ingests, processes, stores, and makes clickstream events queryable via **Athena** in **Parquet format**. Built with cost-efficiency, modularity, and performance in mind, the system is ideal for handling both **batch** and **near real-time** clickstream event ingestion and analysis.

## 📌 Project Overview

This project implements an **event-driven, serverless ETL pipeline** to process **clickstream data** at scale. It leverages AWS managed services to provide a resilient, low-maintenance solution for **clickstream analytics**, storage, and querying.

## 🚀 Architecture Components

The data pipeline consists of the following AWS components:

1. **Amazon API Gateway**
   Exposes an HTTP endpoint to accept incoming clickstream data from client applications.

2. **Amazon Kinesis Data Streams**
   Ingests high-throughput streaming click events in real time.

3. **Amazon Kinesis Firehose**
   Delivers transformed data into S3 in **Parquet** format (Snappy compression), partitioned by `year`, `month`, and `day`. Also stores:

   - **Raw JSONs** (gzip compressed)
   - **Failed events** for debugging

4. **Amazon S3**
   Acts as the centralized data lake for all clickstream data, including:

   - Transformed Parquet files
   - Raw event backups
   - Firehose delivery failures
   - Athena query results

5. **AWS Glue Data Catalog**
   Creates schema definitions and table metadata for Athena to query Parquet files stored in S3.

6. **Amazon Athena**
   Executes ad-hoc SQL queries over S3-stored data without requiring infrastructure provisioning.

7. **AWS Lambda**
   Triggers an Athena query (`MSCK REPAIR TABLE`) to refresh Glue partitions automatically.

8. **Amazon EventBridge**
   Schedules the Lambda partition repair function to run periodically (every 5 minutes).

9. **Google Colab** (for analytics)
   Performs lightweight analytics outside AWS using Athena results.

## Architecture Overview

![AWS serverless architecture for clickstream data pipeline](diagram.jpeg "Optional Title")

## ✨ Key Features

- **Fully Serverless Architecture**
  All AWS components are serverless and pay-as-you-go, making the pipeline **cost-effective**, **scalable**, and highly available.

- **Efficient Storage Format**
  Uses **Parquet with Snappy compression** to optimize storage cost and query performance.

- **Error Handling and Debugging**
  Raw input and failed events are saved to S3 for inspection, enabling **data reliability** and **traceability**.

- **Batch Optimizations**
  API requests can include multiple clickstream events, reducing costs in API Gateway, Kinesis, and Firehose (which bills in 5KB increments).

- **Client-Side Optimization**
  Clickstream data is **Base64-encoded on the client side** to offload processing from API Gateway.

- **Infrastructure as Code (IaC)**
  Deployed using **AWS SAM (Serverless Application Model)** and **CloudFormation**, supporting:

  - Repeatable deployments
  - Version control
  - CI/CD readiness

- **Schema Partitioning**
  Files are stored in a partitioned format (`year/month/day`), supporting optimized queries in Athena.

- **Event-Driven Automation**
  Uses **EventBridge + Lambda** for automated Glue catalog refresh with Athena.

## 🔐 Data Input Format

Incoming data to API Gateway should follow this schema:

```json
{
  "deviceId": "string",
  "data": "base64-encoded string"
}
```

The `data` field is expected to be a **Base64-encoded** representation of a **JSON Lines (JSONL)** formatted string, where each line corresponds to a single clickstream event, for example:

```
{"timestamp": 1717327219, "order": 1, "country": 29, "sessionID": 1, ...}
{"timestamp": 1717327326, "order": 1, "country": 29, "sessionID": 2, ...}
{"timestamp": 1717327400, "order": 2, "country": 29, "sessionID": 2, ...}
```

> Note: `deviceId` will be used as partition key in Kinesis Data Streams.

> Note: While `deviceId` is validated upon arrival at API Gateway, the `data` field is not validated at this stage since it is encoded. Decoding and further validation can occur downstream in the pipeline (e.g., within Kinesis, Firehose, or Lambda).

---

## 🏗️ Production Considerations

To ensure this **clickstream data pipeline** is robust, secure, and scalable in a production environment, the following factors must be addressed:

### 1. Ingestion Rate and API Gateway Limitations

Using **Amazon API Gateway** for high-throughput **clickstream event ingestion** may result in throttling or cost inefficiencies. Alternatives such as **Kinesis Producer Library (KPL)** or direct **Kinesis API** integration can offer better **low-latency** and **cost-effective** performance for real-time data pipelines.

### 2. Client-Side Compression

Compressing clickstream payloads using **Gzip** on the client-side significantly reduces data transfer size—especially for repetitive JSON patterns—leading to lower latency and reduced bandwidth costs.

### 3. Partition Granularity

Current partitioning on `year/month/day` was implemented for experimentation. In production, partition granularity should align with query access patterns to optimize **Athena performance** and **S3 read costs**.

### 4. Monitoring & Observability

Enable comprehensive **real-time monitoring with AWS CloudWatch**:

- Log API Gateway and Lambda invocations
- Set up custom metrics and alarms
- Monitor Kinesis and Firehose delivery errors
  This is essential for **ETL pipeline monitoring**, **data pipeline availability**, and **clickstream data observability**.

### 5. Schema Validation

While the incoming request structure is validated at the API layer, **Base64-decoded clickstream JSONL payloads** are not validated. Implement schema validation or enforcement downstream to ensure **data quality** and reduce ingestion of malformed data.

### 6. Security & Compliance

Implement a robust **data security** model using:

- **Encryption at rest and in transit**
- **AWS IAM roles and policies** for fine-grained access control
- **Anonymization** and data masking for sensitive fields
- Optionally integrate **AWS Lake Formation** for centralized access governance

### 7. Storage Alternatives

While **AWS S3** is used for storing both raw and transformed clickstream data, alternative storage like **DynamoDB** or **Amazon Redshift** could be considered for **low-latency querying** or **session-based analytics** use cases.

### 8. Storage Organization

Currently, all data types (raw, errors, transformed, and Athena results) are stored in different prefixes of a single S3 bucket. For better **data organization**, **auditing**, and **access control**, consider separating them into dedicated S3 buckets.

### 9. Analytics and Visualization

Though **Google Colab** was used for basic analysis, production deployments can benefit from visualization tools like **Amazon QuickSight** or **Grafana** for building real-time **clickstream dashboards** and reports.

### 10. Partitioning Automation

In the current setup, a Lambda function is triggered every 5 minutes via **Amazon EventBridge** to run the `MSCK REPAIR TABLE` command. This is effective when simulating or backfilling historical data where partitions may appear out of order or retroactively.

However, for a real-time **clickstream ingestion pipeline**, it is more efficient to add partitions explicitly based on the current date. You can automate this with a scheduled Lambda function that runs daily at midnight and executes a query like:

```sql
ALTER TABLE your_table_name
ADD PARTITION (year='2025', month='08', day='04')
LOCATION 's3://your-bucket-name/transformed/year=2025/month=08/day=04/';
```

This approach reduces Glue catalog overhead, eliminates redundant operations, and aligns well with event-driven ETL strategies and data delivery pipeline performance.

### 11. Schema Evolution Handling

Schema changes are not currently handled. In case of a schema mismatch, records are stored in the error bucket. Consider implementing **schema versioning** and **data validation** to support evolution and avoid pipeline breaks.

### 12. Data Lineage & Versioning

Add **data lineage tracking** and version control to support **reproducible results**, **audit trails**, and **debugging**. Tools like **AWS Glue Data Catalog**, metadata tagging, and custom logging can facilitate this.

---

With these considerations in place, this project can evolve from a prototype to a **production-grade, scalable ETL pipeline** for **clickstream analytics** using **AWS serverless architecture** and modern **data processing best practices**.

---

## 📚 References

- **Clickstream Data Source**:  
  The clickstream data used for this project was sourced from the following Kaggle dataset:  
  [Clickstream Data for Online Shopping](https://www.kaggle.com/datasets/tunguz/clickstream-data-for-online-shopping)

- **Sources for Analyzing Clickstream Data**:
  - [Clickstream Sales Analysis Notebook](https://www.kaggle.com/code/ewilsonsd/clickstream-sales-analysis/notebook)
  - [Clickstream EDA (Exploratory Data Analysis) Notebook](https://www.kaggle.com/code/ddevvedd/clickstream-eda/notebook)

---

> ✨ Found this project useful? Help make it even better! ⭐️ Star the repo and consider contributing your ideas, improvements, or bug fixes. 🚀 Your contributions are always welcome!

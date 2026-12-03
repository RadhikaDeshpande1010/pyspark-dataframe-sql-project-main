<div align="center">

# PySpark DataFrame & SQL Projects

### Industry-Focused Data Analytics with the Spark DataFrame API and Spark SQL

A portfolio of ten analytics projects that use PySpark DataFrames and Spark SQL to solve realistic business problems in agriculture, aviation, education, energy, healthcare, real estate and more.

[![Python](https://img.shields.io/badge/Python-3.8%2B-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-PySpark-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Spark SQL](https://img.shields.io/badge/Spark-SQL-4479A1?logo=databricks&logoColor=white)](https://spark.apache.org/sql/)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Last Commit](https://img.shields.io/github/last-commit/RadhikaDeshpande1010/pyspark-dataframe-sql-project-main)](https://github.com/RadhikaDeshpande1010/pyspark-dataframe-sql-project-main/commits/master)

</div>

---

## Table of Contents

- [Overview](#overview)
- [Key Features](#key-features)
- [Projects](#projects)
- [Core Concepts Demonstrated](#core-concepts-demonstrated)
- [DataFrame API vs Spark SQL](#dataframe-api-vs-spark-sql)
- [Tech Stack](#tech-stack)
- [Getting Started](#getting-started)
- [Repository Structure](#repository-structure)
- [Typical Workflow](#typical-workflow)
- [Roadmap](#roadmap)
- [Contributing](#contributing)
- [License](#license)
- [Author](#author)

---

## Overview

**PySpark DataFrame & SQL Projects** is a collection of hands-on data analytics case studies built with Apache Spark's **DataFrame API** and **Spark SQL**. Each project takes on a different industry and turns its raw, structured data into clear business insights using distributed, optimized queries.

The repository is intended for:

- **Data engineering and analytics learners** who want practical experience with structured data processing in Spark
- **Job seekers** preparing for data engineering, big data and analytics interviews
- **Practitioners** looking for reference implementations of common DataFrame and SQL patterns

---

## Key Features

| Feature | Description |
|---|---|
| **Domain diversity** | Ten projects covering ten distinct industries |
| **Two query styles** | Analyses written with both the DataFrame API and Spark SQL |
| **Business-oriented** | Each project answers real analytical questions, such as trends, rankings, performance and segmentation |
| **Optimized execution** | Uses Spark's Catalyst optimizer for efficient query planning |
| **Self-contained modules** | Each project lives in its own folder and can be run on its own |

---

## Projects

| No. | Project | Domain | Example Analytical Focus |
|:---:|---------|--------|--------------------------|
| 01 | [Agriculture Analytics](pyspark-dataframe-sql-project-main/Agriculture_Analytics) | Agriculture | Crop yield by region, seasonal production trends, resource usage |
| 02 | [Automobile Analytics](pyspark-dataframe-sql-project-main/Automobile_Analytics) | Automotive | Sales by model and brand, pricing trends, regional demand |
| 03 | [Aviation Analytics](pyspark-dataframe-sql-project-main/Aviation_Analytics) | Aviation | Flight delays, route performance, airline comparisons |
| 04 | [Cinema Analytics](pyspark-dataframe-sql-project-main/Cinema_Analytics) | Media & Entertainment | Box office performance, genre popularity, audience ratings |
| 05 | [Education Analytics](pyspark-dataframe-sql-project-main/Education_Analytics) | Education | Student performance, enrollment trends, course outcomes |
| 06 | [Energy Analytics](pyspark-dataframe-sql-project-main/Energy_Analytics) | Energy & Utilities | Consumption patterns, peak demand, source-wise generation |
| 07 | [Hospital Analytics](pyspark-dataframe-sql-project-main/Hospital_Analytics) | Healthcare | Patient admissions, department load, treatment costs |
| 08 | [Hospitality Analytics](pyspark-dataframe-sql-project-main/Hospitality_Analytics) | Hospitality | Occupancy rates, revenue per room, guest preferences |
| 09 | [Pharma Analytics](pyspark-dataframe-sql-project-main/Pharma_Analytics) | Pharmaceuticals | Drug sales, inventory levels, regional distribution |
| 10 | [Real Estate Analytics](pyspark-dataframe-sql-project-main/Real_Estate_Analytics) | Real Estate | Property prices by location, market trends, listing analysis |

---

## Core Concepts Demonstrated

The projects together cover the essential building blocks of structured data processing in Spark:

| Category | Operations |
|----------|------------|
| **Data Ingestion** | `spark.read.csv()`, `spark.read.json()`, schema inference, explicit `StructType` schemas |
| **Selection & Filtering** | `select()`, `filter()`, `where()`, `withColumn()`, `drop()`, `alias()` |
| **Aggregation** | `groupBy()`, `agg()`, `count()`, `sum()`, `avg()`, `min()`, `max()` |
| **Joins** | Inner, left, right and full outer joins across related datasets |
| **Window Functions** | `rank()`, `dense_rank()`, `row_number()`, `lag()`, `lead()`, running totals |
| **Data Cleaning** | Handling nulls with `na.fill()` / `na.drop()`, type casting, removing duplicates |
| **Spark SQL** | `createOrReplaceTempView()`, `spark.sql()`, CTEs, subqueries, `CASE WHEN` |
| **Built-in Functions** | String, date and conditional functions from `pyspark.sql.functions` |

---

## DataFrame API vs Spark SQL

Many analyses in this repository are shown in both styles, so the two approaches can be compared directly.

<table>
<tr>
<th>DataFrame API</th>
<th>Spark SQL</th>
</tr>
<tr>
<td>

```python
from pyspark.sql.functions import avg, desc

df.groupBy("region") \
  .agg(avg("yield").alias("avg_yield")) \
  .orderBy(desc("avg_yield")) \
  .show()
```

</td>
<td>

```python
df.createOrReplaceTempView("crops")

spark.sql("""
    SELECT region, AVG(yield) AS avg_yield
    FROM crops
    GROUP BY region
    ORDER BY avg_yield DESC
""").show()
```

</td>
</tr>
</table>

Both approaches compile to the same optimized execution plan through Spark's **Catalyst optimizer**.

---

## Tech Stack

| Component | Technology |
|-----------|------------|
| Language | Python 3.8+ |
| Processing Engine | Apache Spark (PySpark) |
| Core APIs | Spark DataFrame API, Spark SQL |
| Runtime | Java 8 / 11 / 17 (required by Spark) |
| Development Environment | PyCharm / Jupyter Notebook / Databricks |

---

## Getting Started

### Prerequisites

- Python 3.8 or later
- Java Development Kit (JDK) 8, 11 or 17
- `pip` package manager

### Installation

```bash
# Clone the repository
git clone https://github.com/RadhikaDeshpande1010/pyspark-dataframe-sql-project-main.git
cd pyspark-dataframe-sql-project-main

# Create and activate a virtual environment (recommended)
python -m venv venv
source venv/bin/activate        # On Windows: venv\Scripts\activate

# Install PySpark
pip install pyspark
```

### Verify the Setup

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("SetupCheck").master("local[*]").getOrCreate()
spark.createDataFrame([(1, "Spark"), (2, "SQL")], ["id", "name"]).show()
spark.stop()
```

### Run a Project

Go to any project folder and run its script or notebook. For example:

```bash
cd pyspark-dataframe-sql-project-main/Agriculture_Analytics
spark-submit <script_name>.py
```

> **Note:** The projects can also be run in **Databricks Community Edition** or **Google Colab** (after `pip install pyspark`) without a local Spark installation.

---

## Repository Structure

```
pyspark-dataframe-sql-project-main/
├── README.md
└── pyspark-dataframe-sql-project-main/
    ├── Agriculture_Analytics/
    ├── Automobile_Analytics/
    ├── Aviation_Analytics/
    ├── Cinema_Analytics/
    ├── Education_Analytics/
    ├── Energy_Analytics/
    ├── Hospital_Analytics/
    ├── Hospitality_Analytics/
    ├── Pharma_Analytics/
    └── Real_Estate_Analytics/
```

Each project folder contains its dataset and the PySpark code for that domain's analysis.

---

## Typical Workflow

Every project follows a consistent analytics pipeline:

```mermaid
flowchart LR
    A[Raw Data] --> B[Load into DataFrame]
    B --> C[Clean and Validate]
    C --> D[Transform and Enrich]
    D --> E[Aggregate and Analyze]
    E --> F[Business Insights]
```

1. **Ingest:** load raw data files into a DataFrame with a defined or inferred schema.
2. **Clean:** handle missing values, fix data types and remove duplicates.
3. **Transform:** add derived columns, filter records and join related datasets.
4. **Analyze:** run aggregations, window functions and SQL queries to compute metrics.
5. **Report:** present the results as business insights.

---

## Roadmap

- [ ] Add data visualizations of the key insights
- [ ] Include sample output and result summaries in each project folder
- [ ] Write results to **Parquet** and **Delta Lake** formats
- [ ] Add performance tuning examples (partitioning, caching, broadcast joins)
- [ ] Turn selected projects into end-to-end ETL pipelines

---

## Contributing

Contributions that improve the quality, accuracy or scope of these projects are welcome.

1. Fork the repository.
2. Create a feature branch: `git checkout -b feature/your-feature-name`
3. Commit your changes: `git commit -m "Describe your change"`
4. Push the branch: `git push origin feature/your-feature-name`
5. Open a Pull Request with a clear description of the change.

To report an error or suggest an improvement, please [open an issue](https://github.com/RadhikaDeshpande1010/pyspark-dataframe-sql-project-main/issues).

---

## Author

**Radhika Deshpande**

- GitHub: [@RadhikaDeshpande1010](https://github.com/RadhikaDeshpande1010)
- LinkedIn: [linkedin.com/in/YOUR-LINKEDIN-ID](https://www.linkedin.com/in/YOUR-LINKEDIN-ID)

If you find this repository useful, please consider giving it a star to support the project.

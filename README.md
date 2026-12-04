# Comparative Data Engineering

*One ETL task. Three engines.*

> **The right engine is the one that fits the data, the workload, and the decision it supports.**

The same workflow, built three ways: **Google Colab with SQLite, Databricks with Pandas, and Databricks with Apache Spark**. The point is not which tool wins. It is how the choice of engine should follow data size, workload, and operational needs.

<img src="EngineSelection.png" alt="Comparison of data-processing engine choices" style="max-width:100%;height:auto;">

## Side by side

| Dimension | Google Colab | Databricks with Pandas | Databricks with Spark |
|---|---|---|---|
| Processing engine | Python and in-memory SQLite | Python and Pandas | Apache Spark / PySpark |
| Execution | Single-node notebook environment | Databricks driver | Distributed Spark environment |
| Typical fit | Prototyping and smaller workloads | Local processing on moderate datasets | Larger workloads suited to distributed processing |
| Main purpose | Interactive development | Lower-overhead tabular processing | Distributed data processing |

<!-- Add one line per engine: rows processed and run time on the same data. -->

Actual capacity depends on data shape, memory, cluster configuration, and transformation complexity.

## The task

The workflow processes Payroll-Based Journal (PBJ) staffing hours for RN, LPN, and CNA roles and aligns them with healthcare facility records. Two analyses come out of it:

- **Chain-level staffing.** Which healthcare chains have the largest staffing volumes, and what share of the analysed data each one holds.
- **Facility and administrator matching.** Facility identifiers and administrator information are matched to produce a targeted list of facilities for further analysis.

These demonstrate data preparation and workflow design. They are not claims about a live healthcare service.

## What stays the same across the engines

1. **Retrieve** the source CSV files programmatically, with Python requests and file-like streams.
2. **Prepare headers and schema.** Columns are detected dynamically and regular expressions clean inconsistent source headers.
3. **Standardize identifiers**, for example zero-padding CMS identifiers.
4. **Join** staffing, facility, and administrator information.
5. **Aggregate** staffing hours into facility-level or chain-level views.

## Automation

Databricks and GitHub Actions workflow components trigger and schedule the notebook-based process. See the repository workflow files for the current configuration.

## Explore

- **Google Colab:** open `colab_notebooks.ipynb` for the single-notebook version with Python and in-memory SQLite.
- **Databricks with Pandas:** import `databricks_python.py` into a Databricks workspace and run it on the driver.
- **Databricks with Spark:** import `databricks_spark.ipynb` and run the PySpark version on a configured cluster.

Runtime and cluster requirements depend on your Databricks environment.

## Part of a larger body of work

This repository is about **choosing and implementing the right processing approach**. It sits beside:

- [Data Pipelines](https://github.com/panxiaoyan225-sudo/Data-Pipelines): ingestion, validation, database integration, and automation.
- [Data-Driven Foresight](https://github.com/panxiaoyan225-sudo/Data-Driven-Foresight): predictive analysis built on structured historical data.

*Note: this repository was developed as a technical assessment demonstrating data engineering and analytical implementation across notebook and distributed-processing environments.*
# End-to-End E-Commerce Sales and Retention Monitoring Pipeline

## Repository Outline

```
ecommerce-sales-retention-monitoring-pipeline
|
├── images/                             # Screenshot from Kibana dashboard
│   ├── introduction & objective.png    # Introduction, background of the study, and objective of the project mainly on dashboard part
│   ├── plot & insight 01.png           # plot and insights of Customer Retention Rate
│   ├── plot & insight 02.png           # plot and insights of Business Overview KPI
│   ├── plot & insight 03.png           # plot and insights of Revenue Contribution by Customer Segment
│   ├── plot & insight 04.png           # plot and insights of Customer Device Distribution
│   ├── plot & insight 05.png           # plot and insights of Revenue Distribution by Product Category
│   ├── plot & insight 06.png           # plot and insights of Monthly Revenue Trend
│   ├── conclusion.png                  # Conclusion from all plot and insight related with main objective
│   └── dashboard full page.pdf         # Full page of the dashboard
├─ program_DAG.py                       # Main python program for automated and scheduled ETL transformation data from PostgreSQL into Elasticsearch database with Airflow
├─ program_DAG_graph.py                 # Graph snapshot results of Airflow DAG process
├─ notebook_GX.ipynb                    # Notebook for validation of clean dataset with Great Expectations
├─ prerequisite_ddl.txt                 # The list of url dataset source, SQL syntax for DDL, and python syntax for DML -- initialization before data in PostgreSQL
├─ data_raw.csv                         # The original dataset from Kaggle
├─ data_clean.csv                       # The cleaned dataset after transformation result from second nodes in DAG
├─ elastic-kibana-m3.ndjson             # Kibana file
├─ docker-compose.yaml                  # Docker compose file including Apache Airflow, PostgreSQL, Elasticsearch, and Kibana
├─ requirements.txt                     # Python dependencies
└─ README.md                            # Project overview explanation
```

## Problem Background

E-commerce is widely used around the world, allowing customers to purchase products easily through digital platforms. With the rapid growth of digital transactions, companies in the e-commerce industry must be able to store, manage, and analyze their transactional data with properly structured and processed to gain knowledge and insights from such valuable data. Transactional data contains valuable information such as product categories, customer demographics, payment details, and purchasing behavior, which can support **business monitoring**, **revenue evaluation**, and **customer retention assessment** when properly processed. In this project, an e-commerce company in Turkey called *Trendyee* collects transaction order data from January 2023 - March 2024 across several cities. As transaction data continues to grow, the company needs more structured and efficient way for data processing and transform raw data into meaningful insights that support business decision-making.

## Project Output

This project output is an end-to-end data pipeline for e-commerce transactional data, including a Directed Acyclic Graph (DAG) Python script orchestrated with **Apache Airflow** for automated and scheduled data processing, data validation using **Great Expectation**, and interactive dashboard visualizations built with **Elasticsearch** and **Kibana**. The pipeline transforms raw transactional data into structured insights, enabling business monitoring of sales performance and customer retention to support data-driven marketing strategies.

## Data

Source of raw Dataset: [Kaggle](https://www.kaggle.com/datasets/umuttuygurr/e-commerce-customer-behavior-and-sales-analysis-tr?select=ecommerce_customer_behavior_dataset_v2.csv)

| Column | Description |
| --- | --- |
| `order_id` | unique line-item level order identifier with format `ORD_xxxxxx-n`, where the suffix (`-n`) represents the `n`-th product from a single order |
| `customer_id` | customer identifier |
| `date` | transaction date |
| `age` | customer age |
| `gender` | customer gender | 
| `city` | customer's residence city |
| `product_category` | product category of a single order |
| `unit_price` | price per unit of product |
| `quantity` | quantity of product purchased |
| `discount_amount` | discount applied for the order |
| `total_amount` | final amount paid |
| `payment_method` | payment method of transaction order |
| `device_type` | device used for the order |
| `session_duration_minutes` | session time in minutes |
| `pages_viewed` | number of pages being viewed |
| `is_returning_customer` | returning status of the customer (`true` : returning customer, `false`: non-returning customer) |
| `delivery_time_days` | delivery duration of the order in days |
| `customer_rating` | satisfaction rating from the customer |

Dataset characteristics:
- Total 17049 rows and 18 columns
- No missing values and duplicated data

The new column `order_group_id` is made after transformation with below details:

| Column | Description |
| --- | --- |
| `order_group_id` | parent order identifier extracted from `order_id`, represents the overall order before product-level breakdown |

## Method

The approach of this project focuses on structured and automated data pipeline to transform raw transactional data into business monitoring dashboards. The workflow consist of the following steps:

1. **DAG with Apache Airflow**   
   The automated and scheduled DAG data pipeline for the ETL process is orchestrated using Apache Airflow and consists of 3 nodes of main tasks: **Fetch from PostgreSQL** >> **Data Cleaning** >> **Post to Elasticsearch**. First, the raw data is **extracted** from PostgreSQL database. Second, the raw data is getting **transformed** into cleaned and structured data. Third and final task, the cleaned data is **loaded** into Elasticsearch database. The DAG is scheduled to run every Saturday at 9:10, 9:20, 9:30 WIB (GMT+7), starting from 2 November 2024.

2. **Data Validation with Great Expectation**   
   The cleaned data generated from second node on DAG is validated using Great Expectations to ensure data quality, consistency, and schema reliability before being for further analysis.

3. **Dashboard Visualization with Elastic-Kibana**   
   Business monitoring dashboard is created in Kibana with six visualizations plot and insights including sales performance, revenue contribution, customer retention rate, and product category distribution.
   

## Stacks

All of the program used in the DAG script and notebook for validation used **python** programming language:
- **Main libraries for DAG script**: `sqlalchemy`, `datetime`, `elasticsearch`
- **Great-Expectation libraries**: `great_expectations`
- **Additional libraries**: `pandas`, `psycopg2`
> Versions of libraries used: `great_expectations==0.18.22`, `psycopg2==2.9.10`, `sqlalchemy==1.4.54`, `elasticsearch==7.13.4`   
> **Python version used: 3.9**

Additional program from **docker compose** file used:
- **Apache Airflow 2.3.4** (workflow orchestration)
- **Elasticsearch 7.13.0** (search & analytics engine)
- **Kibana 7.13.0** (data visualization interface)
- **PostgreSQL 13** (relational database)
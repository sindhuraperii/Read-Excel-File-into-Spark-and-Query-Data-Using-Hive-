# 🛒 Read Excel File into Spark and Query Data Using Hive

![Python](https://img.shields.io/badge/Python-3.13-blue)
![PySpark](https://img.shields.io/badge/PySpark-4.0.5-orange)
![Hive](https://img.shields.io/badge/Hive-Metastore-yellow)
![Parquet](https://img.shields.io/badge/Parquet-Partitioned-green)
![pandas](https://img.shields.io/badge/pandas-150458)
![Matplotlib](https://img.shields.io/badge/Matplotlib-11557c)

A big-data case study that loads a two-year retail Excel workbook into Apache Spark, stores it as a partitioned Hive table in Parquet format, and answers business questions with SQL.

[🔗 Open the Colab Notebook](https://colab.research.google.com/drive/1vkF99qO1guugN3iTeJeCsa5Ok5VWjxLf?usp=sharing)
---

## 🚀 Executive Summary

Spark cannot read `.xlsx` files directly, and raw retail data is full of cancellations, returns, and rows with no customer. This project builds a small but complete pipeline: convert the Excel workbook to CSV, load it into Spark, clean it, save it as a **Hive table partitioned by year**, and query it with Spark SQL.

The cleaned table holds **805,549 transactions** covering December 2009 to December 2011. On top of it, the project answers practical questions: which countries and products bring in the most revenue, when sales peak, how loyal customers are, and which products are bought together.

## 🎯 What It Solves

Retail teams often have transaction data in spreadsheets that is too large or too messy to analyze by hand. Common problems include:

- Excel files that Spark cannot read directly.
- Cancellations, negative quantities, zero-price rows, and missing customer IDs that distort revenue.
- Column names with spaces that cause trouble in Hive.
- Slow queries when every query scans the entire table.
- No clear view of seasonality, customer loyalty, or cross-selling opportunities.

## 💡 What You'll See

- 📥 Automatic download of the dataset from the UCI repository
- 🔄 Excel-to-CSV conversion that merges both yearly sheets (1,067,371 rows)
- 🧹 A cleaning step that reduces the data to 805,549 valid sales rows
- 🗄️ A Hive table (`retail_db.transactions`) stored as Parquet, partitioned by year
- 📊 Seven SQL analyses: country revenue, monthly trend, top products, customer segmentation, window functions, basket analysis, and a partition-pruning performance test
- 📈 Three charts exported as PNG files

## 🔁 Core Workflow

1. Install Java 17 and the Python libraries, then start PySpark with Hive support.
2. Download `online_retail_II.xlsx` from UCI and convert both sheets into one `retail.csv` with pandas.
3. Load the CSV into a Spark DataFrame with schema inference.
4. Rename columns to `snake_case`, drop invalid rows, and add `revenue`, `year`, and `month` columns.
5. Save the result as a Parquet table, partitioned by `year`, in a Hive database.
6. Run SQL queries against the table and plot the results.
7. Compare a single-partition query with a full-table query and inspect the execution plan.

## 🧱 Pipeline Architecture

```
online_retail_II.xlsx (2 sheets, UCI repository)
        ↓
pandas: read both sheets → concat → retail.csv (1,067,371 rows)
        ↓
Spark DataFrame (header + schema inference)
        ↓
Clean: rename columns · drop null customer_id · quantity > 0 · unit_price > 0
        ↓
Hive table retail_db.transactions (Parquet, partitioned by year) → 805,549 rows
        ↓
Spark SQL analyses → Charts (monthly revenue · top countries · top products)
```

## 🧠 Methodology

### Cleaning Rules

| Rule | Reason |
|------|--------|
| Rename columns to `snake_case` | Hive column names should not contain spaces |
| Drop rows with no `customer_id` | Customer-level analysis needs an identifier |
| Keep `quantity > 0` | Removes cancellations and returns |
| Keep `unit_price > 0` | Removes zero-price adjustments |
| Cast `customer_id` to integer | The column is read as a decimal (for example, `13085.0`) |
| Add `revenue = quantity × unit_price` | Used by every analysis |
| Add `year` and `month` from `invoice_date` | Used for partitioning and trend analysis |

### Why Partition by Year?

Parquet is a columnar format, and partitioning stores each year in its own folder (`year=2009`, `year=2010`, `year=2011`). A query that filters on `year` can skip the other folders entirely, which is called *partition pruning*. The performance step of the notebook tests this.

### Hive in This Project

The notebook runs Spark with `enableHiveSupport()`, which provides a Hive-compatible metastore (an embedded Derby database created in the Colab session) and the `CREATE DATABASE` / `saveAsTable` workflow. It does not connect to a separate Hadoop cluster.

## 🗃️ Dataset

| Property | Value |
|----------|-------|
| Name | Online Retail II |
| Source | [UCI Machine Learning Repository](https://archive.ics.uci.edu/dataset/502/online+retail+ii) |
| Content | Transactions of a UK-based online gift-ware retailer, Dec 2009 – Dec 2011 |
| File | `online_retail_II.xlsx`, two sheets: `Year 2009-2010` and `Year 2010-2011` |
| Raw rows | 1,067,371 |
| Clean rows | 805,549 |

**Columns:** `Invoice`, `StockCode`, `Description`, `Quantity`, `InvoiceDate`, `Price`, `Customer ID`, `Country`.

The dataset is not stored in this repository because of its size. The notebook downloads it automatically.

## 🦾 Tech Stack

| Tool | Role in this project | Reference |
|------|----------------------|-----------|
| Google Colab | Browser-based Python environment | [8] |
| Python 3 | Programming language | — |
| Java 17 (OpenJDK) | Required by Spark | — |
| Apache Spark / PySpark 4.0.5 | Distributed data processing and Spark SQL | [1], [2] |
| Apache Hive support | Metastore and table management | [3], [5] |
| Apache Parquet | Columnar storage format | — |
| pandas | Excel reading and CSV conversion | [6] |
| Matplotlib | Charts | [7] |
| GitHub | Hosts the code, notebook, and this README | — |

## 📂 Project Structure

```
Read-Excel-into-Spark-and-Query-with-Hive/
├── README.md                                        # This file
├── Read_Excel_into_Spark_and_Query_with_Hive.ipynb  # Full notebook with comments
├── .gitignore                                       # Keeps large data files out of the repo
└── images/                                          # Output screenshots and charts
    ├── 01_schema_and_row_count.png
    ├── 02_monthly_revenue.png
    ├── 03_top_countries.png
    ├── 04_top_products.png
    └── 05_partition_timing.png
```

## ⚙️ Setup

### Option 1: Google Colab (recommended)

1. Click the **Open in Colab** link at the top of this README.
2. Click **Runtime → Run all**.
3. The dataset downloads automatically and every result appears as its cell finishes.

No local installation is required. The notebook installs Java 17 and the Python libraries itself.

### Option 2: Run locally

1. Install Java 17 and Python 3.10 or newer.
2. Install the libraries:
   ```bash
   pip install pyspark pandas openpyxl matplotlib
   ```
3. Remove the `!apt-get` line and the `JAVA_HOME` line, or set `JAVA_HOME` to your Java 17 path.
4. Change the warehouse path (`/content/spark-warehouse`) to a folder on your machine.
5. Run the notebook with Jupyter.

### Expected Output

- Spark version prints `4.0.5` and `SHOW DATABASES` lists `default`.
- The Excel step prints both sheet names and `Total rows: 1067371`.
- The cleaning step prints `Clean rows: 805549`.
- The Hive table count query returns `805549`.
- `SHOW PARTITIONS` lists `year=2009`, `year=2010`, and `year=2011`.

## 📊 Results

### Output Screenshots

Monthly revenue:

![Monthly revenue](<img width="2472" height="981" alt="image" src="https://github.com/user-attachments/assets/e853026e-18d4-433b-8624-b4e98952db55" />)

Top 10 countries by revenue:

![Top countries](<img width="2468" height="1229" alt="image" src="https://github.com/user-attachments/assets/1df8ed86-3b45-4259-ba83-d868dc7198d7" />)

Top 10 products by revenue:

![Top products](<img width="2481" height="1225" alt="image" src="https://github.com/user-attachments/assets/2c60a0e8-56f3-492d-b651-451ad241ad5e" />)

### Top 10 Countries by Revenue

| Country | Total revenue (£) | Customers |
|---------|------------------:|----------:|
| United Kingdom | 14,723,147.52 | 5,350 |
| EIRE | 621,631.11 | 5 |
| Netherlands | 554,232.34 | 22 |
| Germany | 431,262.46 | 107 |
| France | 355,257.47 | 95 |
| Australia | 169,968.11 | 15 |
| Spain | 109,178.53 | 41 |
| Switzerland | 100,365.34 | 22 |
| Sweden | 91,549.72 | 19 |
| Denmark | 69,862.19 | 12 |

### Top 10 Products by Revenue

| Product | Revenue (£) | Units sold |
|---------|------------:|-----------:|
| REGENCY CAKESTAND 3 TIER | 286,486.30 | 24,899 |
| WHITE HANGING HEART T-LIGHT HOLDER | 252,072.46 | 93,640 |
| PAPER CRAFT , LITTLE BIRDIE | 168,469.60 | 80,995 |
| Manual *(not a product)* | 152,340.57 | 9,803 |
| JUMBO BAG RED RETROSPOT | 136,980.08 | 75,759 |
| ASSORTED COLOUR BIRD ORNAMENT | 127,074.17 | 79,913 |
| POSTAGE *(not a product)* | 126,563.04 | 5,333 |
| PARTY BUNTING | 103,880.23 | 23,607 |
| MEDIUM CERAMIC TOP STORAGE JAR | 81,416.73 | 77,916 |
| PAPER CHAIN KIT 50'S CHRISTMAS | 79,594.33 | 29,477 |

### Customer Segmentation

| Customers | Repeat customers | Repeat rate | Average spend per customer |
|----------:|-----------------:|------------:|---------------------------:|
| 5,878 | 4,255 | 72.39% | £3,018.62 |

### Most Frequent Product Pairs (Top 100 Products)

| Item A | Item B | Invoices together |
|--------|--------|------------------:|
| 21733 | 85123A | 1,155 |
| 22386 | 85099B | 1,064 |
| 20725 | 20727 | 1,009 |
| 82482 | 82494L | 993 |
| 85099B | 85099F | 952 |

### Partition Pruning Test

| Query | Run times (s) | Average of last two runs (s) |
|-------|---------------|-----------------------------:|
| Filtered (`WHERE year = 2011`) | 0.78, 0.46, 0.36 | 0.41 |
| Baseline (all years) | 0.47, 0.49, 0.42 | 0.45 |

## 🔍 Key Findings

### Revenue Is Concentrated in the UK

The United Kingdom produced £14.7 million of the roughly £17.7 million total, about 83% of all revenue, with 5,350 customers. Every other country is far smaller. EIRE ranks second with only 5 customers, which means a handful of large accounts drive its revenue.

### Strong Autumn Seasonality

Revenue climbs from September and peaks in November in both years. November 2010 is the best month overall at £1,172,336, and November 2011 ranks second at £1,161,817. The weakest month is February 2011 at £447,137. December 2011 drops sharply because the dataset ends in early December, so that month is incomplete.

### Customers Come Back

About 72% of customers placed more than one order, which points to strong loyalty. The average spend of £3,018 per customer is likely pulled upward by large wholesale buyers, since many customers of this retailer are businesses.

### Best Sellers and Data Noise

The Regency Cakestand and the White Hanging Heart T-Light Holder lead on revenue. "Manual" and "POSTAGE" appear in the top 10 even though they are not products, so a stricter cleaning step could filter them out.

### Products Sell in Groups

The most frequent pair appears together on 1,155 invoices. Several pairs involve neighboring stock codes, which suggests variants of the same product family and supports bundling or cross-selling offers.

### Partition Pruning

The filtered query averaged 0.41 s against 0.45 s for the full-table query. The difference is small because the dataset is small and the query only needs two columns. The execution plan shows Spark reading only the `revenue` and `year` columns from the Parquet files. The benefit of partitioning grows as the table gets larger.

## 🧩 Design Choices

| Choice | Benefit | Trade-off |
|--------|---------|-----------|
| Convert Excel to CSV first | Lets Spark read the data with its native CSV reader | Adds an extra step and a large intermediate file |
| Parquet format | Compact, columnar, fast for aggregations | Not human-readable |
| Partition by `year` | Queries on one year skip the others | Only three partitions, so the gain is modest |
| Top-100 limit in basket analysis | Keeps the self-join fast | Misses pairs involving rarer products |

## 💡 Insights

- Cleaning decisions change the answer. Removing cancellations and rows with no customer cut the data by about 25%, so documenting every rule matters.
- Partitioning is a design choice made before the queries are written. Pick a column that queries often filter on.
- Non-product rows such as postage and manual adjustments should be flagged or removed before any product-level report.

## ⚠️ Limitations

- Spark runs in local mode on a single Colab machine, so the timing results do not represent a real cluster.
- The dataset is small by big-data standards, so partition pruning shows only a small time gain.
- Rows without a customer ID were dropped, which removes some real sales (for example, guest checkouts).
- Cancellations were excluded rather than netted against the original orders.
- The basket analysis reports stock codes only and covers only the top 100 products.
- December 2011 is a partial month.
- Timings come from three runs each and vary with the Colab machine.

## 🏁 Conclusion

This project built an end-to-end pipeline that reads an Excel workbook into Spark, cleans 1,067,371 raw rows down to 805,549 valid sales, stores them as a year-partitioned Parquet table in a Hive database, and answers business questions with SQL. The analysis shows a business that depends heavily on the UK market, peaks every autumn, retains most of its customers, and sells many products in recurring combinations. The partition test confirmed the table layout works as designed, though the data is too small to show a large speedup.

**Future work.** Future extensions include removing non-product rows such as POSTAGE and Manual, netting cancellations against orders, joining product descriptions into the basket analysis, adding RFM (recency, frequency, monetary) customer segments, running the pipeline on a real Spark cluster, and testing partitioning on a larger dataset.

## 📚 References

1. M. Zaharia et al., "Apache Spark: A unified engine for big data processing," *Communications of the ACM*, vol. 59, no. 11, pp. 56–65, 2016.
2. M. Armbrust et al., "Spark SQL: Relational data processing in Spark," in *Proc. ACM SIGMOD*, 2015, pp. 1383–1394.
3. A. Thusoo et al., "Hive: A warehousing solution over a map-reduce framework," *Proc. VLDB Endowment*, vol. 2, no. 2, pp. 1626–1629, 2009.
4. D. Chen, "Online Retail II," UCI Machine Learning Repository, 2019. https://archive.ics.uci.edu/dataset/502/online+retail+ii
5. Apache Spark Documentation, "Hive Tables." https://spark.apache.org/docs/latest/sql-data-sources-hive-tables.html
6. W. McKinney, "Data structures for statistical computing in Python," in *Proc. 9th Python in Science Conf.*, 2010, pp. 56–61.
7. J. D. Hunter, "Matplotlib: A 2D graphics environment," *Computing in Science & Engineering*, vol. 9, no. 3, pp. 90–95, 2007.
8. Google Colaboratory. https://colab.research.google.com

## 👥 Authors

Gayathri Sindhura Peri

-- Databricks notebook source
-- DBTITLE 1,Cell 1
-- MAGIC %md
-- MAGIC # 🌱 Seed Data — Data Quality Workshop
-- MAGIC Run all cells to create tables and seed 60 days of clean KPI data.

-- COMMAND ----------

-- DBTITLE 1,Cell 2
-- Drop tables if they exist (clean slate)
DROP TABLE IF EXISTS default.daily_kpi_log;
DROP TABLE IF EXISTS default.agent_findings;

-- COMMAND ----------

-- DBTITLE 1,Cell 3
-- MAGIC %python
-- MAGIC # Create KPI table using Python (bypassing Hive metastore default location)
-- MAGIC from pyspark.sql.types import StructType, StructField, LongType, DateType, StringType, IntegerType, DoubleType
-- MAGIC
-- MAGIC kpi_schema = StructType([
-- MAGIC     StructField("Id", LongType(), True),
-- MAGIC     StructField("RunDate", DateType(), True),
-- MAGIC     StructField("PipelineName", StringType(), True),
-- MAGIC     StructField("PipelineStatus", StringType(), True),
-- MAGIC     StructField("DurationSeconds", IntegerType(), True),
-- MAGIC     StructField("AvgDurationSeconds", IntegerType(), True),
-- MAGIC     StructField("RowsRead", IntegerType(), True),
-- MAGIC     StructField("RowsWritten", IntegerType(), True),
-- MAGIC     StructField("ErrorMessage", StringType(), True),
-- MAGIC     StructField("KPIName", StringType(), True),
-- MAGIC     StructField("KPIValue", DoubleType(), True),
-- MAGIC     StructField("PreviousDayValue", DoubleType(), True),
-- MAGIC     StructField("DayOverDayChangePct", DoubleType(), True),
-- MAGIC     StructField("ExpectedMin", DoubleType(), True),
-- MAGIC     StructField("ExpectedMax", DoubleType(), True),
-- MAGIC     StructField("AggregationType", StringType(), True)
-- MAGIC ])
-- MAGIC
-- MAGIC kpi_df = spark.createDataFrame([], kpi_schema)
-- MAGIC kpi_df.write.format("delta").mode("overwrite").option("path", "/Workspace/Users/<your-email@example.com>/daily_kpi_log").saveAsTable("default.daily_kpi_log")
-- MAGIC print("✅ Created default.daily_kpi_log")

-- COMMAND ----------

-- DBTITLE 1,Cell 4
-- MAGIC %python
-- MAGIC # Create agent findings table using Python
-- MAGIC from pyspark.sql.types import StructType, StructField, LongType, DateType, StringType, TimestampType
-- MAGIC
-- MAGIC findings_schema = StructType([
-- MAGIC     StructField("Id", LongType(), True),
-- MAGIC     StructField("SourceRowId", LongType(), True),
-- MAGIC     StructField("RunDate", DateType(), True),
-- MAGIC     StructField("PipelineName", StringType(), True),
-- MAGIC     StructField("KPIName", StringType(), True),
-- MAGIC     StructField("AggregationType", StringType(), True),
-- MAGIC     StructField("AgentName", StringType(), True),
-- MAGIC     StructField("AnomalyType", StringType(), True),
-- MAGIC     StructField("Severity", StringType(), True),
-- MAGIC     StructField("Description", StringType(), True),
-- MAGIC     StructField("Hypothesis", StringType(), True),
-- MAGIC     StructField("NotifiedTeam", StringType(), True),
-- MAGIC     StructField("NotifiedUsers", StringType(), True),
-- MAGIC     StructField("NotificationMsg", StringType(), True),
-- MAGIC     StructField("DetectedAt", TimestampType(), True)
-- MAGIC ])
-- MAGIC
-- MAGIC findings_df = spark.createDataFrame([], findings_schema)
-- MAGIC findings_df.write.format("delta").mode("overwrite").option("path", "/Workspace/Users/<your-email@example.com>/agent_findings").saveAsTable("default.agent_findings")
-- MAGIC print("✅ Created default.agent_findings")

-- COMMAND ----------

-- DBTITLE 1,Cell 5
-- MAGIC %python
-- MAGIC # Generate and insert 60 days × 5 KPIs of clean data
-- MAGIC import math
-- MAGIC
-- MAGIC PIPELINES = {
-- MAGIC     "Revenue":     ("PL_Revenue_Daily",  "Daily",  80000.0, 150000.0, 180),
-- MAGIC     "Revenue_YTD": ("PL_Revenue_Daily",  "YTD",    None,    None,     180),
-- MAGIC     "Orders":      ("PL_Orders_Daily",   "Daily",  800.0,   1500.0,   120),
-- MAGIC     "Returns":     ("PL_Returns_Daily",  "Daily",  20.0,    80.0,     60),
-- MAGIC     "AOV":         ("PL_Revenue_Daily",  "Daily",  95.0,    115.0,    180),
-- MAGIC }
-- MAGIC
-- MAGIC DAYS = 60
-- MAGIC rows = []
-- MAGIC cumulative_revenue = 0.0
-- MAGIC prev = {}
-- MAGIC row_id = 0
-- MAGIC
-- MAGIC for day_offset in range(DAYS, 0, -1):
-- MAGIC     jitter = math.sin(day_offset * 2.7) * 0.08
-- MAGIC     weekday = day_offset % 7
-- MAGIC     wk_factor = 0.65 if weekday >= 5 else 1.0
-- MAGIC
-- MAGIC     for kpi, (pipe, agg, exp_min, exp_max, avg_dur) in PIPELINES.items():
-- MAGIC         if kpi == "Revenue":
-- MAGIC             base_val = round(115000 * wk_factor + 115000 * jitter, 2)
-- MAGIC         elif kpi == "Orders":
-- MAGIC             base_val = round(1150 * wk_factor + 1150 * jitter * 0.5, 0)
-- MAGIC         elif kpi == "Returns":
-- MAGIC             base_val = round(50 + 30 * jitter, 0)
-- MAGIC         elif kpi == "AOV":
-- MAGIC             base_val = round(105 + 10 * jitter, 2)
-- MAGIC         elif kpi == "Revenue_YTD":
-- MAGIC             cumulative_revenue += prev.get("Revenue", 115000.0)
-- MAGIC             base_val = round(cumulative_revenue, 2)
-- MAGIC         else:
-- MAGIC             base_val = 0
-- MAGIC
-- MAGIC         prev_val = prev.get(kpi)
-- MAGIC         d_o_d = None
-- MAGIC         if prev_val and prev_val != 0:
-- MAGIC             d_o_d = round((base_val - prev_val) / prev_val * 100, 2)
-- MAGIC         prev[kpi] = base_val
-- MAGIC
-- MAGIC         dur = max(30, int(avg_dur + avg_dur * jitter * 0.3))
-- MAGIC         rows_base = int(base_val) if kpi in ("Orders", "Returns") else int(base_val / 10)
-- MAGIC         rows_read = rows_base + int(rows_base * jitter * 0.1)
-- MAGIC         rows_written = rows_read
-- MAGIC
-- MAGIC         rows.append((
-- MAGIC             row_id, day_offset, pipe, "Succeeded", dur, avg_dur,
-- MAGIC             rows_read, rows_written, None, kpi, float(base_val),
-- MAGIC             float(prev_val) if prev_val is not None else None,
-- MAGIC             float(d_o_d) if d_o_d is not None else None,
-- MAGIC             float(exp_min) if exp_min is not None else None,
-- MAGIC             float(exp_max) if exp_max is not None else None,
-- MAGIC             agg
-- MAGIC         ))
-- MAGIC         row_id += 1
-- MAGIC
-- MAGIC print(f"Generated {len(rows)} rows")

-- COMMAND ----------

-- DBTITLE 1,Cell 6
-- MAGIC %python
-- MAGIC # Insert rows using Spark DataFrame
-- MAGIC from pyspark.sql import functions as F
-- MAGIC
-- MAGIC columns = [
-- MAGIC     "Id", "DayOffset", "PipelineName", "PipelineStatus",
-- MAGIC     "DurationSeconds", "AvgDurationSeconds", "RowsRead", "RowsWritten",
-- MAGIC     "ErrorMessage", "KPIName", "KPIValue", "PreviousDayValue",
-- MAGIC     "DayOverDayChangePct", "ExpectedMin", "ExpectedMax", "AggregationType"
-- MAGIC ]
-- MAGIC
-- MAGIC df = spark.createDataFrame(rows, columns)
-- MAGIC
-- MAGIC # Convert DayOffset to actual date
-- MAGIC df = df.withColumn("RunDate", F.date_sub(F.current_date(), F.col("DayOffset"))) \
-- MAGIC        .drop("DayOffset")
-- MAGIC
-- MAGIC # Write to Delta table
-- MAGIC df.write.mode("overwrite").saveAsTable("default.daily_kpi_log")
-- MAGIC
-- MAGIC count = spark.table("default.daily_kpi_log").count()
-- MAGIC print(f"✅ Seeded {count} rows into default.daily_kpi_log")

-- COMMAND ----------

-- DBTITLE 1,Cell 7
SELECT '✅ Tables ready' AS status,
       (SELECT COUNT(*) FROM default.daily_kpi_log) AS kpi_rows,
       (SELECT COUNT(*) FROM default.agent_findings) AS findings_rows;

-- COMMAND ----------

-- DBTITLE 1,Cell 8
-- Quick preview
SELECT * FROM default.daily_kpi_log ORDER BY RunDate DESC, KPIName LIMIT 20;

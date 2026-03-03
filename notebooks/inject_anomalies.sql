-- Databricks notebook source
-- DBTITLE 1,Cell 1
-- MAGIC %md
-- MAGIC # 💉 Inject Anomalies
-- MAGIC Run after **seed_data** to create the "dirty" state for the demo.
-- MAGIC 
-- MAGIC 5 anomalies targeting different detection capabilities:
-- MAGIC | # | Day | Anomaly | Detected By |
-- MAGIC |---|-----|---------|-------------|
-- MAGIC | 1 | Today | PL_Returns FAILED + NULL KPI | Platform Monitor |
-- MAGIC | 2 | Day-3 | Revenue & Orders zero rows | Platform Monitor |
-- MAGIC | 3 | Day-7 | Revenue_YTD decreased −50k | Report Validator |
-- MAGIC | 4 | Day-14 | Duration 900s vs avg 180s | Platform Monitor |
-- MAGIC | 5 | Day-30 | AOV = $250 (max is $115) | Report Validator |

-- COMMAND ----------

-- DBTITLE 1,1️⃣ Today – PL_Returns pipeline FAILED
UPDATE default.daily_kpi_log
SET    PipelineStatus = 'Failed',
       KPIValue       = NULL,
       RowsRead       = 0,
       RowsWritten    = 0,
       ErrorMessage   = 'Connection timeout after 300 s - source API unreachable'
WHERE  RunDate = date_sub(current_date(), 0)
       AND PipelineName = 'PL_Returns_Daily';

-- COMMAND ----------

-- DBTITLE 1,2️⃣ Day-3 – Revenue & Orders zero rows
UPDATE default.daily_kpi_log
SET    RowsRead    = 0,
       RowsWritten = 0,
       KPIValue    = 0
WHERE  RunDate = date_sub(current_date(), 3)
       AND PipelineName IN ('PL_Revenue_Daily', 'PL_Orders_Daily')
       AND AggregationType = 'Daily';

-- COMMAND ----------

-- DBTITLE 1,3️⃣ Day-7 – Revenue_YTD dropped −50k
UPDATE default.daily_kpi_log
SET    KPIValue            = PreviousDayValue - 50000,
       DayOverDayChangePct = -2.50
WHERE  RunDate = date_sub(current_date(), 7)
       AND KPIName = 'Revenue_YTD';

-- COMMAND ----------

-- DBTITLE 1,4️⃣ Day-14 – Duration spike 900s
UPDATE default.daily_kpi_log
SET    DurationSeconds = 900
WHERE  RunDate = date_sub(current_date(), 14)
       AND PipelineName = 'PL_Revenue_Daily'
       AND AggregationType = 'Daily';

-- COMMAND ----------

-- DBTITLE 1,5️⃣ Day-30 – AOV range breach $250
UPDATE default.daily_kpi_log
SET    KPIValue            = 250.00,
       DayOverDayChangePct = 138.10
WHERE  RunDate = date_sub(current_date(), 30)
       AND KPIName = 'AOV';

-- COMMAND ----------

-- DBTITLE 1,✅ Verify injected anomalies
SELECT Id, RunDate, PipelineName, KPIName, AggregationType,
       PipelineStatus, KPIValue, ExpectedMin, ExpectedMax,
       DurationSeconds, AvgDurationSeconds, ErrorMessage
FROM default.daily_kpi_log
WHERE PipelineStatus = 'Failed'
   OR (KPIValue = 0 AND ExpectedMin > 0)
   OR (AggregationType = 'YTD' AND KPIValue < PreviousDayValue)
   OR (AvgDurationSeconds > 0 AND DurationSeconds > AvgDurationSeconds * 3)
   OR (ExpectedMax IS NOT NULL AND KPIValue > ExpectedMax * 2)
   OR KPIValue IS NULL
ORDER BY RunDate DESC;

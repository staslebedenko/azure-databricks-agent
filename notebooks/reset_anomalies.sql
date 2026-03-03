-- Databricks notebook source
-- DBTITLE 1,Cell 1
-- MAGIC %md
-- MAGIC # 🔄 Reset Anomalies
-- MAGIC Run after **inject_anomalies** to revert the 5 anomalies back to clean state.
-- MAGIC Also clears the `agent_findings` table so agents start fresh.
-- MAGIC 
-- MAGIC | # | Day | What gets restored |
-- MAGIC |---|-----|--------------------|
-- MAGIC | 1 | Today | PL_Returns → Succeeded, KPI restored |
-- MAGIC | 2 | Day-3 | Revenue & Orders rows/KPI restored |
-- MAGIC | 3 | Day-7 | Revenue_YTD restored to PreviousDayValue + daily avg |
-- MAGIC | 4 | Day-14 | Duration restored to AvgDurationSeconds |
-- MAGIC | 5 | Day-30 | AOV restored to midpoint of expected range |

-- COMMAND ----------

-- DBTITLE 1,1️⃣ Today – Restore PL_Returns to Succeeded
UPDATE default.daily_kpi_log
SET    PipelineStatus = 'Succeeded',
       KPIValue       = ROUND((ExpectedMin + ExpectedMax) / 2, 2),
       RowsRead       = CAST((ExpectedMin + ExpectedMax) / 2 AS INT),
       RowsWritten    = CAST((ExpectedMin + ExpectedMax) / 2 AS INT),
       ErrorMessage   = NULL
WHERE  RunDate = date_sub(current_date(), 0)
       AND PipelineName = 'PL_Returns_Daily';

-- COMMAND ----------

-- DBTITLE 1,2️⃣ Day-3 – Restore Revenue & Orders rows and KPI
UPDATE default.daily_kpi_log
SET    RowsRead    = CAST((ExpectedMin + ExpectedMax) / 2 / 10 AS INT),
       RowsWritten = CAST((ExpectedMin + ExpectedMax) / 2 / 10 AS INT),
       KPIValue    = ROUND((ExpectedMin + ExpectedMax) / 2, 2)
WHERE  RunDate = date_sub(current_date(), 3)
       AND PipelineName IN ('PL_Revenue_Daily', 'PL_Orders_Daily')
       AND AggregationType = 'Daily';

-- COMMAND ----------

-- DBTITLE 1,3️⃣ Day-7 – Restore Revenue_YTD (must be ≥ previous day)
UPDATE default.daily_kpi_log
SET    KPIValue            = PreviousDayValue + 115000,
       DayOverDayChangePct = ROUND(115000.0 / NULLIF(PreviousDayValue, 0) * 100, 2)
WHERE  RunDate = date_sub(current_date(), 7)
       AND KPIName = 'Revenue_YTD';

-- COMMAND ----------

-- DBTITLE 1,4️⃣ Day-14 – Restore duration to average
UPDATE default.daily_kpi_log
SET    DurationSeconds = AvgDurationSeconds
WHERE  RunDate = date_sub(current_date(), 14)
       AND PipelineName = 'PL_Revenue_Daily'
       AND AggregationType = 'Daily';

-- COMMAND ----------

-- DBTITLE 1,5️⃣ Day-30 – Restore AOV to midpoint of expected range
UPDATE default.daily_kpi_log
SET    KPIValue            = ROUND((ExpectedMin + ExpectedMax) / 2, 2),
       DayOverDayChangePct = 0.0
WHERE  RunDate = date_sub(current_date(), 30)
       AND KPIName = 'AOV';

-- COMMAND ----------

-- DBTITLE 1,🧹 Clear agent findings
TRUNCATE TABLE default.agent_findings;

-- COMMAND ----------

-- DBTITLE 1,✅ Verify – no anomalies remain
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

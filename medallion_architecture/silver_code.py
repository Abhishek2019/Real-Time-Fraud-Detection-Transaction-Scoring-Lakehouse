# Databricks notebook source
catalog = "workspace"
schema = "credit_card_transactions"
bronze_table = "bronze_table"

schema_location = "schema_location"
checkpoint_location = "checkpoint_volume"
output_table = "silver_table"

# COMMAND ----------

"/Volumes/"
catalog+"/"+schema+"/"+schema_location+"/"+output_table+"_schema"

# COMMAND ----------

df_silver = (
    spark.readStream.format("delta")
    .table(catalog+"."+schema+"."+bronze_table)
)

# COMMAND ----------

from pyspark.sql import functions as F, Window as W

df_silver = df_silver.withColumn("event_time", F.to_timestamp("event_time"))


# COMMAND ----------

# df_silver.createOrReplaceTempView("silver_view")

# COMMAND ----------

# spark.catalog.dropTempView("silver_view")

# COMMAND ----------

(df_silver.writeStream
   .format("delta")
   .option("checkpointLocation", "/Volumes/"+catalog+"/"+schema+"/"+checkpoint_location+"/"+output_table+"_checkpoint")
   .outputMode("append")
   .trigger(availableNow=True)
   .table(catalog+"."+schema+"."+output_table)
)

# COMMAND ----------

# %sql
# select
# card_id,
# event_time,
# count(transaction_id) over(partition by card_id
# order by event_time
# RANGE BETWEEN INTERVAL '9 days' PRECEDING AND CURRENT ROW) as count_transactions_10d,
# sum(amount) over(partition by card_id 
# order by event_time
# RANGE BETWEEN INTERVAL '9 days' PRECEDING AND CURRENT ROW) as sum_amount_10d
# from silver_view
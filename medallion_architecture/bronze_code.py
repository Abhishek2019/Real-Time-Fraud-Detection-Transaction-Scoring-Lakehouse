# Databricks notebook source
catalog = "workspace"
schema = "credit_card_transactions"
landing_volume = "00_landing"

schema_location = "schema_location"
checkpoint_location = "checkpoint_volume"
output_table = "bronze_table"


# COMMAND ----------

catalog+"/"+schema+"/"+schema_location+"/"+output_table+"_schema"
catalog+"/"+schema+"/"+landing_volume

# COMMAND ----------

df = (spark.readStream.format("cloudFiles")
      .option("cloudFiles.format","json")
      .option("cloudFiles.schemaLocation", "/Volumes/"+catalog+"/"+schema+"/"+schema_location+"/"+output_table+"_schema")
      .option("cloudFiles.inferColumnTypes","true")
      .load("/Volumes/"+catalog+"/"+schema+"/"+landing_volume)
     )

# COMMAND ----------

query = (
    df.writeStream
      .format("delta")
      .option("checkpointLocation", "/Volumes/"+catalog+"/"+schema+"/"+checkpoint_location+"/"+output_table+"_checkpoint")
      .trigger(availableNow=True)
      .table(catalog+"."+schema+"."+output_table)
)

# COMMAND ----------

out = spark.sql(f'''
          select * from {catalog}.{schema}.{output_table}
          ''')

display(out)

# COMMAND ----------


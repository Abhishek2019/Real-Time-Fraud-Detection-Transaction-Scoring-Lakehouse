# Databricks notebook source
catalog = "workspace"
schema = "credit_card_transactions"
silver_table = "silver_table"

schema_location = "schema_location"
checkpoint_location = "checkpoint_volume"
output_table = "gold_table"

# COMMAND ----------

df_gold = (
    spark.read.format("delta")
    .table(catalog+"."+schema+"."+silver_table)
)

# COMMAND ----------

from pyspark.sql import functions as F, window as w

# COMMAND ----------

# Feature Building

## Rolling Window Features


### amt_mean_10d, amt_std_10d, amt_median_10d, amt_mad_10d

rolling_window_10d =(
    df_gold.groupBy("card_id","customer_id")
    .agg(
        F.sum("amount").alias("sum_amount")
    )
)

type(rolling_window_10d)


# COMMAND ----------

display(rolling_window_10d)

# COMMAND ----------



# COMMAND ----------



# COMMAND ----------

Real-time features (rolling windows)

Compute these continuously per card_id (and some per device_id / email_hash):

Monetary outlier

amt_mean_90d, amt_std_90d, amt_median_90d, amt_mad_90d

Z-score: z_amt = (amount - amt_mean_90d) / (amt_std_90d + 1e-9)

Robust z: rz_amt = 0.6745 * (amount - median) / (MAD + 1e-9) (handles skew)

Velocity

txn_count_5m/1h/24h (per card_id, device_id, email_hash)

distinct_merchants_24h

first_seen_device_for_card_30d (boolean)

Geo/merchant context

last_geo and geo_hop_km_2h (Haversine to last txn)

new_merchant_for_card_90d (boolean)

mcc_novelty_90d (boolean or rarity score)

Risky patterns (lightweight rules)

amount > p95_amount_card_90d * 2

geo_hop_km_2h > 1500

txn_count_5m(card_id) >= 3 OR txn_count_5m(device_id) >= 3

Decision policy (simple & effective)

Compute an OutlierScore ∈ [0, 1] and map to actions:

OutlierScore = sigmoid(
      0.9 * clip(|rz_amt|, 0, 8)
    + 0.7 * I(geo_hop_km_2h > 1500)
    + 0.6 * I(new_merchant_for_card_90d)
    + 0.5 * I(txn_count_5m_card >= 3)
    + 0.4 * I(first_seen_device_for_card_30d)
)


Actions

score < 0.35 → APPROVE

0.35 ≤ score < 0.7 → CHALLENGE (step-up)

score ≥ 0.7 → DECLINE (or CHALLENGE+manual review for high-value)

Tune thresholds to hit your desired approval rate vs fraud catch.

# COMMAND ----------

# MAGIC %sql
# MAGIC select
# MAGIC card_id,
# MAGIC event_time,
# MAGIC count(transaction_id) over(partition by card_id
# MAGIC order by event_time
# MAGIC RANGE BETWEEN INTERVAL '9 days' PRECEDING AND CURRENT ROW) as count_transactions_10d,
# MAGIC sum(amount) over(partition by card_id 
# MAGIC order by event_time
# MAGIC RANGE BETWEEN INTERVAL '9 days' PRECEDING AND CURRENT ROW) as sum_amount_10d
# MAGIC from silver_view

# COMMAND ----------


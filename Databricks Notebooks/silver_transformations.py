# Databricks notebook source
import os
import sys
from typing import List
from pyspark.sql import DataFrame
from pyspark.sql.window import Window
from pyspark.sql.functions import *
from pyspark.sql.types import *
from delta.tables import DeltaTable

# COMMAND ----------

current_dir = os.getcwd()

sys.path.append(current_dir)

# COMMAND ----------

# MAGIC %md
# MAGIC ### **CUSTOMERS**

# COMMAND ----------

df_customers = spark.read.table("pyspark_dbt.bronze.customers")

# COMMAND ----------

df_customers = df_customers.withColumn("domain", split(col("email"), "@")[1])
#display(df_customers)

# COMMAND ----------

df_customers = df_customers.withColumn('phone_number', regexp_replace('phone_number',r"[^0-9]",""))
#display(df_customers)

# COMMAND ----------

df_customers = df_customers.withColumn('full_name', concat_ws(" ",col('first_name'),col('last_name')))
df_customers = df_customers.drop('first_name','last_name')
#display(df_customers)

# COMMAND ----------

from utils.custom_utils import transformations

# COMMAND ----------

cust_obj = transformations()

cust_df_trns = cust_obj.dedup(df_customers, ['customer_id'],'last_updated_timestamp')
#display(cust_df_trns)

# COMMAND ----------

df_customers = cust_obj.process_timestamp(cust_df_trns)
#display(df_customers)

# COMMAND ----------



if not spark.catalog.tableExists("pyspark_dbt.silver.customers"):

    df_customers.write.format("delta")\
        .mode("append")\
        .saveAsTable("pyspark_dbt.silver.customers")

else:

    cust_obj.upsert(spark,df_customers,['customer_id'], 'customers', 'last_updated_timestamp')

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from pyspark_dbt.silver.customers

# COMMAND ----------

# MAGIC %md
# MAGIC ### **DRIVERS**

# COMMAND ----------

df_driver = spark.read.table("pyspark_dbt.bronze.drivers")
display(df_driver)


# COMMAND ----------

df_driver = df_driver.withColumn('phone_number', regexp_replace('phone_number',r"[^0-9]",""))

# COMMAND ----------

df_driver = df_driver.withColumn('full_name', concat_ws(" ",col('first_name'),col('last_name')))
df_driver = df_driver.drop('first_name','last_name')

# COMMAND ----------

driver_obj = transformations()

# COMMAND ----------

df_driver = driver_obj.dedup(df_driver,['driver_id'], 'last_updated_timestamp')
df_driver = driver_obj.process_timestamp(df_driver)

# COMMAND ----------

if not spark.catalog.tableExists("pyspark_dbt.silver.drivers"):

    df_driver.write.format("delta")\
        .mode("append")\
        .saveAsTable("pyspark_dbt.silver.drivers")

else:

    driver_obj.upsert(spark,df_driver,['driver_id'], 'drivers', 'last_updated_timestamp')

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from pyspark_dbt.silver.drivers

# COMMAND ----------

# MAGIC %md
# MAGIC ### **LOCATIONS**

# COMMAND ----------

df_loc = spark.read.table("pyspark_dbt.bronze.locations")
display(df_loc)

# COMMAND ----------

loc_obj = transformations()
df_loc = loc_obj.dedup(df_loc,['location_id'], 'last_updated_timestamp')
df_loc = loc_obj.process_timestamp(df_loc)
if not spark.catalog.tableExists("pyspark_dbt.silver.locations"):

    df_loc.write.format("delta")\
        .mode("append")\
        .saveAsTable("pyspark_dbt.silver.locations")

else:

    loc_obj.upsert(spark,df_loc,['location_id'], 'locations', 'last_updated_timestamp')


# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from pyspark_dbt.silver.locations

# COMMAND ----------

# MAGIC %md
# MAGIC ### **PAYMENTS**

# COMMAND ----------

df_payments = spark.read.table("pyspark_dbt.bronze.payments")
display(df_payments)


# COMMAND ----------

df_payments = df_payments.withColumn("online_payment_status", 
            when( ((col("payment_method") == "Card") & (col("payment_status") == "Success")), "online-success")\
            .when(((col("payment_method") == "Card") & (col("payment_status") == "Failed")), "online-failed")\
            .when(((col("payment_method") == "Card") & (col("payment_status") == "Pending")), "online-pending")\
            .otherwise("offline")
            )

display(df_payments)

# COMMAND ----------

payment_obj = transformations()
df_payments = payment_obj.dedup(df_payments,['payment_id'], 'last_updated_timestamp')
df_payments = payment_obj.process_timestamp(df_payments)

# COMMAND ----------

if not spark.catalog.tableExists("pyspark_dbt.silver.payments"):

    df_payments.write.format("delta")\
        .mode("append")\
        .saveAsTable("pyspark_dbt.silver.payments")

else:
    payment_obj.upsert(spark,df_payments,['payment_id'], 'payments', 'last_updated_timestamp')

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from pyspark_dbt.silver.payments

# COMMAND ----------

# MAGIC %md
# MAGIC ### **VEHICLES**

# COMMAND ----------

df_vehicle = spark.read.table("pyspark_dbt.bronze.vehicles")
display(df_vehicle)

# COMMAND ----------

df_vehicle = df_vehicle.withColumn("make", upper(col("make")))
display(df_vehicle)

# COMMAND ----------

vehical_obj = transformations()
df_vehicle = vehical_obj.dedup(df_vehicle,['vehicle_id'], 'last_updated_timestamp')
df_vehicle = vehical_obj.process_timestamp(df_vehicle)

# COMMAND ----------

if not spark.catalog.tableExists("pyspark_dbt.silver.vehicles"):

    df_vehicle.write.format("delta")\
        .mode("append")\
        .saveAsTable("pyspark_dbt.silver.vehicles")

else:

    vehical_obj.upsert(spark,df_vehicle,['vehicle_id'], 'vehicles', 'last_updated_timestamp')

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from pyspark_dbt.silver.vehicles

# COMMAND ----------


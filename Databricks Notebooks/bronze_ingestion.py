# Databricks notebook source
# MAGIC %md
# MAGIC ### **SPARK STREAMING**

# COMMAND ----------

entities = ['customers', 'trips','drivers','locations','payments','vehicles']

# COMMAND ----------

for entity in entities:
    
    df_batch = spark.read.format("csv")\
        .option("header", True)\
        .option("inferSchema", True)\
        .load(f"/Volumes/pyspark_dbt/source/source_data/{entity}/")

    schema_entity = df_batch.schema
    
    df = spark.readStream.format("csv")\
        .option("header", True)\
        .schema(schema_entity)\
        .load(f"/Volumes/pyspark_dbt/source/source_data/{entity}/")

    df.writeStream\
        .format("delta")\
        .outputMode("append")\
        .option("checkpointLocation", f"/Volumes/pyspark_dbt/bronze/checkpoint/{entity}")\
        .trigger(once=True)\
        .toTable(f"pyspark_dbt.bronze.{entity}")


# COMMAND ----------


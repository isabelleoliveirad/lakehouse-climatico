# Databricks notebook source
# MAGIC %md
# MAGIC # 00 — Estrutura do Unity Catalog
# COMMAND ----------
spark.sql('CREATE CATALOG IF NOT EXISTS clima')
for schema in ['bronze','silver','gold']:
    spark.sql(f'CREATE SCHEMA IF NOT EXISTS clima.{schema}')
for volume in ['landing','checkpoints']:
    spark.sql(f'CREATE VOLUME IF NOT EXISTS clima.bronze.{volume}')
display(spark.sql('SHOW VOLUMES IN clima.bronze'))

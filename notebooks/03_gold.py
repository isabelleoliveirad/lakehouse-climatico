# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Gold: duas perguntas de negócio
# MAGIC 1. Como temperatura e chuva variam por mês em cada cidade?
# MAGIC 2. Como as cidades se comparam por ano, incluindo dias com precipitação de pelo menos 1 mm?
# COMMAND ----------
spark.sql('''CREATE OR REPLACE TABLE clima.gold.clima_mensal
COMMENT 'Indicadores mensais por cidade; chuva é soma dos totais diários em mm'
AS SELECT cidade, year(data) ano, month(data) mes, count(*) dias,
 round(avg(temp_media_c),2) temperatura_media_c,
 round(sum(precipitacao_mm),2) precipitacao_total_mm,
 min(temp_min_c) temperatura_min_c, max(temp_max_c) temperatura_max_c
FROM clima.silver.observacoes GROUP BY cidade, year(data), month(data)''')
spark.sql('''CREATE OR REPLACE TABLE clima.gold.resumo_anual
COMMENT 'Indicadores anuais por cidade; dia chuvoso definido como precipitação >= 1 mm'
AS SELECT cidade, year(data) ano, count(*) dias,
 round(avg(temp_media_c),2) temperatura_media_c,
 round(sum(precipitacao_mm),2) precipitacao_total_mm,
 count_if(precipitacao_mm >= 1) dias_chuvosos,
 max(temp_max_c) temperatura_max_c
FROM clima.silver.observacoes GROUP BY cidade, year(data)''')
# COMMAND ----------
# Conferência de cobertura em cada cidade e ano, e não apenas do total global.
checks = spark.sql('''WITH s AS (SELECT cidade,year(data) ano,count(*) dias FROM clima.silver.observacoes GROUP BY cidade,year(data)),
 m AS (SELECT cidade,ano,sum(dias) dias FROM clima.gold.clima_mensal GROUP BY cidade,ano),
 a AS (SELECT cidade,ano,sum(dias) dias FROM clima.gold.resumo_anual GROUP BY cidade,ano)
SELECT coalesce(s.cidade,m.cidade,a.cidade) cidade, coalesce(s.ano,m.ano,a.ano) ano,
 s.dias silver, m.dias gold_mensal, a.dias gold_anual
FROM s FULL OUTER JOIN m ON s.cidade=m.cidade AND s.ano=m.ano
FULL OUTER JOIN a ON coalesce(s.cidade,m.cidade)=a.cidade AND coalesce(s.ano,m.ano)=a.ano''')
display(checks)
assert checks.count()>0
assert checks.where('silver IS NULL OR gold_mensal IS NULL OR gold_anual IS NULL OR silver <> gold_mensal OR silver <> gold_anual').count()==0
print('Gold x Silver: contagens conferidas por cidade e ano')
display(spark.table('clima.gold.clima_mensal').orderBy('cidade','ano','mes'))
display(spark.table('clima.gold.resumo_anual').orderBy('ano','cidade'))

# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Silver: contrato, qualidade e MERGE
# MAGIC Grão: cidade e dia civil local. Escopo: ano completo solicitado, ambas as cidades, sem excluir dias secos. A versão é o timestamp UTC da extração, pois a API não informa revisão por registro.
# COMMAND ----------
from pyspark.sql import functions as F, Window
import calendar

dbutils.widgets.dropdown('cidade','sao_paulo',['sao_paulo','campinas'])
dbutils.widgets.text('ano','2025')
cidade = dbutils.widgets.get('cidade')
ano = int(dbutils.widgets.get('ano'))
assert cidade in ['sao_paulo','campinas']
n = 366 if calendar.isleap(ano) else 365
bronze = spark.table(f'clima.bronze.{cidade}_raw')
# A revisão mais recente por cidade e ano substitui as anteriores na fonte do MERGE.
recorte = bronze.where(F.col('ano') == ano)
w = Window.partitionBy('ano').orderBy(F.desc('versao'),F.desc('caminho'))
ultima = recorte.withColumn('rn',F.row_number().over(w)).where('rn=1')
assert ultima.count()==1, 'Bronze vazia para o ano solicitado'
print(f'Escopo: {recorte.count()} snapshots do ano; {recorte.count()-1} revisões anteriores fora do MERGE; 1 snapshot vigente')
schema = 'STRUCT<daily:STRUCT<time:ARRAY<STRING>,temperature_2m_min:ARRAY<DOUBLE>,temperature_2m_mean:ARRAY<DOUBLE>,temperature_2m_max:ARRAY<DOUBLE>,precipitation_sum:ARRAY<DOUBLE>>>'
d = ultima.select('versao','caminho',F.from_json('json_original',schema).alias('r')).select('versao','caminho','r.daily.*')
assert d.where('time IS NULL').count()==0
longa = d.select('versao','caminho',F.explode(F.arrays_zip('time','temperature_2m_min','temperature_2m_mean','temperature_2m_max','precipitation_sum')).alias('dia'))
obs = longa.select(F.lit(cidade).alias('cidade'),F.to_date('dia.time').alias('data'),
    F.col('dia.temperature_2m_min').alias('temp_min_c'),F.col('dia.temperature_2m_mean').alias('temp_media_c'),
    F.col('dia.temperature_2m_max').alias('temp_max_c'),F.col('dia.precipitation_sum').alias('precipitacao_mm'),
    'versao', 'caminho')
print('Bronze vigente (dias) =',n,'; Silver candidata =',obs.count())
assert obs.count()==n
# Inspeção antes das regras, para que limites sejam examináveis.
display(obs.select('temp_min_c','temp_media_c','temp_max_c','precipitacao_mm').summary('count','min','max'))
# COMMAND ----------
# Regras baseadas na unidade e no contrato da API. Uma violação faz o Job falhar; nenhuma linha é descartada silenciosamente.
regras = {
    'chave_nula': 'cidade IS NULL OR data IS NULL',
    'fora_do_ano': f'data IS NULL OR year(data) <> {ano}',
    'temperatura_inconsistente': 'temp_min_c IS NULL OR temp_media_c IS NULL OR temp_max_c IS NULL OR temp_min_c > temp_media_c OR temp_media_c > temp_max_c',
    'precipitacao_invalida': 'precipitacao_mm IS NULL OR precipitacao_mm < 0',
    'versao_invalida': "versao IS NULL OR length(versao) <> 20"
}
violacoes = {nome: obs.where(cond).count() for nome,cond in regras.items()}
violacoes['linhas_em_chaves_duplicadas'] = (obs.groupBy('cidade','data').count().where('count>1').agg(F.coalesce(F.sum('count'),F.lit(0))).first()[0])
print('Data Quality (linhas violadoras):',violacoes)
assert all(v==0 for v in violacoes.values()), 'Falha de qualidade: corrigir antes de gravar Silver'
# COMMAND ----------
spark.sql('''CREATE TABLE IF NOT EXISTS clima.silver.observacoes (
 cidade STRING NOT NULL COMMENT 'Identificador da cidade',
 data DATE NOT NULL COMMENT 'Dia civil America/Sao_Paulo',
 temp_min_c DOUBLE COMMENT 'Temperatura mínima diária a 2 m, Celsius',
 temp_media_c DOUBLE COMMENT 'Temperatura média diária a 2 m, Celsius',
 temp_max_c DOUBLE COMMENT 'Temperatura máxima diária a 2 m, Celsius',
 precipitacao_mm DOUBLE COMMENT 'Precipitação total diária, milímetros',
 versao STRING NOT NULL COMMENT 'Timestamp UTC da extração, YYYYMMDDHHMMSSffffff',
 caminho STRING COMMENT 'Arquivo original usado no MERGE'
) USING DELTA COMMENT 'Uma observação de reanálise ERA5-Land por cidade e dia' ''')
obs.createOrReplaceTempView('observacoes_candidatas')
merge = '''MERGE INTO clima.silver.observacoes t
USING observacoes_candidatas s ON t.cidade=s.cidade AND t.data=s.data
WHEN MATCHED AND s.versao > t.versao THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *'''

def executar_merge():
    r = spark.sql(merge).collect()[0].asDict()
    print('MERGE:',r)
    return r
primeiro = executar_merge()
segundo = executar_merge()
assert int(segundo['num_affected_rows']) == 0, 'Segundo MERGE alterou linhas'
print('Idempotência: segundo MERGE = 0 linhas afetadas')
# COMMAND ----------
final = spark.table('clima.silver.observacoes').where((F.col('cidade')==cidade)&(F.year('data')==ano))
assert final.count()==n
assert final.groupBy('cidade','data').count().where('count>1').count()==0
print(f'Bronze vigente={n}; Silver={final.count()}')
display(final.orderBy('data').limit(10))

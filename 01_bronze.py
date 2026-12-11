# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Extração e Bronze incremental
# MAGIC Uma resposta JSON original por cidade/ano/revisão. O arquivo é imutável. O checkpoint identifica os arquivos já ingeridos.
# COMMAND ----------
from pyspark.sql import functions as F
import json
from pathlib import Path

dbutils.widgets.dropdown('cidade','sao_paulo',['sao_paulo','campinas'])
dbutils.widgets.text('ano','2025')
dbutils.widgets.dropdown('extrair','sim',['sim','nao'])
cidade = dbutils.widgets.get('cidade')
ano = int(dbutils.widgets.get('ano'))
extrair_api = dbutils.widgets.get('extrair') == 'sim'
assert cidade in ['sao_paulo','campinas']
assert 1950 <= ano < __import__('datetime').date.today().year, 'Use um ano completo de ERA5-Land'
raiz = '/Volumes/clima/bronze/landing'
import argparse
import calendar
import json
from datetime import datetime, date, timedelta, timezone
from pathlib import Path
import requests

CIDADES = {'sao_paulo': (-23.5505, -46.6333), 'campinas': (-22.9056, -47.0608)}
CAMPOS = ['temperature_2m_min','temperature_2m_mean','temperature_2m_max','precipitation_sum']
URL = 'https://archive-api.open-meteo.com/v1/archive'

def extrair(cidade, ano, raiz):
    lat, lon = CIDADES[cidade]
    params = dict(latitude=lat, longitude=lon, start_date=f'{ano}-01-01',
                  end_date=f'{ano}-12-31', daily=','.join(CAMPOS),
                  timezone='America/Sao_Paulo', models='era5_land',
                  temperature_unit='celsius', precipitation_unit='mm')
    resposta = requests.get(URL, params=params, timeout=90)
    resposta.raise_for_status()
    dados = resposta.json()
    diario = dados['daily']
    n = 366 if calendar.isleap(ano) else 365
    datas = [(date(ano,1,1)+timedelta(days=i)).isoformat() for i in range(n)]
    if diario['time'] != datas or any(len(diario[c]) != n for c in CAMPOS):
        raise ValueError('Datas ou tamanhos dos arrays divergentes da janela pedida')
    pasta = Path(raiz)/cidade/f'ano={ano}'
    pasta.mkdir(parents=True, exist_ok=True)
    arquivos = sorted(pasta.glob('snapshot_*.json'))
    # Ignora metadados voláteis da resposta, como generationtime_ms.
    if arquivos and json.loads(arquivos[-1].read_bytes())['daily'] == diario:
        arquivo = arquivos[-1]
    else:
        versao = datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S%f')
        arquivo = pasta/f'snapshot_{versao}.json'
        arquivo.write_bytes(resposta.content)
    assert json.loads(arquivo.read_bytes())['daily'] == diario
    print(f'{cidade} {ano}: HTTP {resposta.status_code}; API={n}; landing={len(json.loads(arquivo.read_bytes())["daily"]["time"])}; {arquivo}')
    return arquivo

# COMMAND ----------
if extrair_api:
    extrair(cidade, ano, raiz)
pasta = Path(raiz)/cidade/f'ano={ano}'
arquivos = sorted(pasta.glob('snapshot_*.json'))
assert arquivos, f'Nenhum arquivo na landing: {pasta}'
# Conferência também quando o arquivo veio do script local.
n = 366 if calendar.isleap(ano) else 365
for arquivo in arquivos:
    d = json.loads(arquivo.read_bytes())['daily']
    assert d['time'] == [(date(ano,1,1)+timedelta(days=i)).isoformat() for i in range(n)]
    assert all(len(d[c]) == n for c in CAMPOS)
print(f'Landing: {len(arquivos)} arquivos; {n} dias por resposta; total histórico={len(arquivos)*n}')
# COMMAND ----------
tabela = f'clima.bronze.{cidade}_raw'
checkpoint = f'/Volumes/clima/bronze/checkpoints/{cidade}'
spark.sql(f'''CREATE TABLE IF NOT EXISTS {tabela} (
    json_original STRING COMMENT 'Corpo original da API em UTF-8',
    caminho STRING COMMENT 'Arquivo de origem',
    versao STRING COMMENT 'Timestamp UTC da extração no nome do arquivo',
    ano INT COMMENT 'Ano consultado',
    ingerido_em TIMESTAMP COMMENT 'Momento da ingestão Bronze'
) USING DELTA COMMENT 'Uma linha por resposta original da Open-Meteo' ''')
antes = spark.table(tabela).count()
stream = (spark.readStream.format('cloudFiles')
    .option('cloudFiles.format','binaryFile')
    .option('cloudFiles.partitionColumns','')
    .option('pathGlobFilter','snapshot_*.json')
    .load(f'{raiz}/{cidade}'))
bronze = stream.select(F.col('content').cast('string').alias('json_original'),
    F.col('path').alias('caminho'),
    F.regexp_extract('path',r'snapshot_([0-9]{20})\.json$',1).alias('versao'),
    F.regexp_extract('path',r'ano=([0-9]{4})/',1).cast('int').alias('ano'),
    F.current_timestamp().alias('ingerido_em'))
q = (bronze.writeStream.option('checkpointLocation',checkpoint)
    .trigger(availableNow=True).toTable(tabela))
q.awaitTermination()
depois = spark.table(tabela).count()
print(f'{tabela}: novas linhas nesta execução={depois-antes}; total={depois}')
# COMMAND ----------
res = spark.table(tabela).where(F.col('ano')==ano).select('caminho','versao',
    F.size(F.from_json(F.get_json_object('json_original','$.daily.time'),'array<string>')).alias('dias'))
display(res)
assert res.count() == len(arquivos), 'Quantidade de arquivos da landing difere da Bronze'
assert res.where(F.col('dias')!=n).count()==0
print(f'Landing x Bronze: {len(arquivos)} = {res.count()} arquivos; {n} dias por arquivo')

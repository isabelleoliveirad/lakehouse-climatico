"""Extração Open-Meteo. Executável localmente e adaptada na Bronze."""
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

if __name__ == '__main__':
    p = argparse.ArgumentParser()
    p.add_argument('--ano', type=int, default=2025)
    p.add_argument('--raiz', default='landing')
    args = p.parse_args()
    for cidade in CIDADES:
        extrair(cidade, args.ano, args.raiz)

# Lakehouse Climático

## Objetivo

Desenvolver um pipeline de engenharia de dados utilizando a arquitetura medalhão no Databricks Free Edition para analisar a temperatura e a precipitação na cidade de São Paulo durante 2025.

## Pergunta de negócio

Como a temperatura e a precipitação variaram ao longo de 2025 na cidade de São Paulo?

## Fonte de dados

- API pública: Open-Meteo Historical Weather API.
- Modelo meteorológico: ERA5.
- Período: 01/01/2025 a 31/12/2025.
- Granularidade: diária.
- Coordenadas: -23.5505, -46.6333.
- Fonte: https://open-meteo.com/en/docs/historical-weather-api

Os dados correspondem a estimativas de reanálise meteorológica, não a medições diretas de estações.

## Tecnologias utilizadas

- Databricks Free Edition
- Python
- PySpark
- SQL
- Delta Lake
- Unity Catalog
- Auto Loader
- Databricks Asset Bundles
- GitHub

## Arquitetura medalhão

API Open-Meteo → Landing → Bronze → Silver → Gold.

### Landing

Armazenamento das respostas originais da API em formato JSON, organizadas por cidade, ano e versão da extração.

### Bronze

Ingestão incremental utilizando Auto Loader, Delta Lake e checkpoints, com preservação dos dados originais.

Tabela: `clima.bronze.sao_paulo_raw`.

### Silver

Transformação dos dados, aplicação de schema explícito, seleção da versão mais recente e utilização de MERGE para garantir idempotência.

Chave composta: cidade e data.

Tabela: `clima.silver.observacoes`.

### Data Quality

Foram implementadas seis verificações:

1. Ausência de chaves nulas.
2. Validação do ano solicitado.
3. Consistência das temperaturas.
4. Precipitação não nula e não negativa.
5. Validação da versão dos registros.
6. Ausência de chaves duplicadas.

### Gold

Criação de duas tabelas analíticas:

- `clima.gold.clima_mensal`
- `clima.gold.resumo_anual`

## Resultados

| Indicador | Resultado |
|---|---:|
| Registros diários na Silver | 365 |
| Temperatura média anual | 20,01 °C |
| Precipitação anual | 1.038 mm |
| Dias chuvosos (≥ 1 mm) | 147 |
| Temperatura máxima anual | 34,3 °C |

## Orquestração

O pipeline foi configurado por meio do arquivo `databricks.yml`, com parâmetros e dependências entre as tarefas.

Fluxo de execução:

Setup → Bronze → Silver → Gold.

Em 11/12/2026, o Job pipeline_clima foi executado com sucesso, com duração de 1 minuto e 47 segundos. Todas as quatro tarefas foram concluídas.

## Desafios e soluções

Durante o desenvolvimento, as regras de Data Quality identificaram valores inválidos de precipitação na extração inicial com ERA5-Land. A substituição pelo modelo ERA5 permitiu corrigir o problema sem desativar as regras de qualidade.

O escopo final foi delimitado à cidade de São Paulo, mantendo a parametrização dos notebooks para possibilitar futuras expansões.

## Conclusão

O projeto demonstrou a implementação de um pipeline de dados automatizado, incremental e parametrizável, com validação de qualidade, controle de versões e geração de indicadores analíticos.

## Autora

Isabelle Dias de Oliveira

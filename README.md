# Lakehouse Climático

Projeto educacional de engenharia de dados no Databricks Free Edition. Como a temperatura e a precipitação variaram em 2025 em São Paulo e Campinas?

## Fonte e escopo

[Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api), modelo ERA5-Land, dados de reanálise (estimativas em grade, não observações diretas de estações). Coordenadas: São Paulo (-23.5505, -46.6333), Campinas (-22.9056, -47.0608). Fuso America/Sao_Paulo; ano civil completo; temperaturas em °C e precipitação em mm. Uso educacional, atribuição à Open-Meteo e aos dados ERA5-Land/Copernicus. Sem chave de API.

## Arquitetura

```mermaid
flowchart TD
 A[API Open-Meteo] --> B[Landing JSON por cidade e ano]
 B --> C[Bronze SP]
 B --> D[Bronze Campinas]
 C --> E[Silver observacoes]
 D --> E
 E --> F[Gold clima mensal]
 E --> G[Gold resumo anual]
```

- Landing: corpo original da API, em arquivos imutáveis `cidade/ano=YYYY/snapshot_TIMESTAMP.json`. Validação dos dias solicitados e do comprimento dos arrays.
- Bronze: uma resposta por linha em Delta; JSON original preservado, auditoria e checkpoint por cidade. Auto Loader ingere arquivos novos. O parâmetro `cidade` determina caminho e tabela, `ano` determina extração e conferência.
- Silver: uma linha por cidade/dia; chave composta `(cidade,data)`; schema explícito. Temperaturas e precipitação numéricas, datas DATE. Uma revisão mais recente do ano por cidade; não excluir dias secos. A API não oferece versão de linha, portanto a versão é o instante UTC da extração; snapshots iguais não geram arquivo novo, e um MERGE só atualiza com versão maior. Não se afirma que a versão representa uma atualização oficial do provedor.
- Data quality: chave não nula e única, ano correto, temperaturas não nulas e ordenadas min ≤ média ≤ max, precipitação não nula/não negativa e versão válida. Violações são contadas; qualquer falha interrompe o Job sem gravar a Silver candidata.
- Gold: `clima_mensal` (sazonalidade), `resumo_anual` (comparação por cidade, incluindo dias com precipitação >= 1 mm). Contagem de dias em ambas conferida contra a Silver, por cidade e ano.

## Execução

Crie repositório público com README, conecte via Git folder e importe os notebooks e arquivos mantendo caminhos. Execute `00_setup`, depois `01_bronze` com cada cidade, `02_silver` com cada cidade e `03_gold`. Em seguida faça deploy do bundle `databricks.yml` e execute `pipeline_clima`. Os notebooks usam Serverless; ajuste extensão no YAML se importados como `.ipynb`.

Se a API for bloqueada pela rede do Free Edition: no computador, instale `requests` e rode `python scripts/extrair_local.py --ano 2025`. Faça upload dos JSON originais nos diretórios correspondentes do volume `/Volumes/clima/bronze/landing/` (preserve nomes). Use `extrair=nao` nos widgets e no Job. Guarde a saída real da extração local como evidência.

## Conferências e evidências (preencher depois de executar)

Valores esperados para 2025 em carga inicial sem revisões, não resultados medidos: 365 dias por cidade, 730 na Silver, 24 grupos mensais, 2 grupos anuais. Cada Gold deve somar 730 dias. Segundo MERGE: 0 linhas afetadas. Segunda Bronze sem arquivos novos: 0 linhas novas.

| Evidência | Resultado medido |
|---|---|
| HTTP e contagem API/landing por cidade | Pendente |
| Bronze por cidade e segunda execução | Pendente |
| Silver e contagem das regras de qualidade | Pendente |
| Segundo MERGE por cidade | Pendente |
| Gold mensal e anual x Silver | Pendente |
| Job completo (print) | Pendente |

Registre bloqueios e decisões reais após a execução. Não publique tokens nem credenciais. Guia da disciplina: https://ckoliveiraa.github.io/lakehouse-sismico/projeto-final.html

# Trabalho final — Datalake de tracking DadosPro

**Aluno:** Bernardo Weber da Silva
**Repositório:** https://github.com/Webersz/Trabalho-final-Raposo

## Entrega por aula (ZIPs)

Cada ZIP contém: print do bucket (S3), print do Data Catalog com o schema, print da execução com sucesso do ETL Job, o(s) arquivo(s) do job (`.py`), print da consulta no Athena e o CSV gerado pelo Athena.

| Aula / job | ZIP |
| --- | --- |
| Bronze | [zips/bronze_Bernardo_Weber_da_Silva.zip](zips/bronze_Bernardo_Weber_da_Silva.zip) |
| Silver | [zips/silver_Bernardo_Weber_da_Silva.zip](zips/silver_Bernardo_Weber_da_Silva.zip) |
| Gold — funil | [zips/gold_funil_Bernardo_Weber_da_Silva.zip](zips/gold_funil_Bernardo_Weber_da_Silva.zip) |
| Gold — engajamento | [zips/gold_engajamento_Bernardo_Weber_da_Silva.zip](zips/gold_engajamento_Bernardo_Weber_da_Silva.zip) |
| Gold — receita e aquisição | [zips/gold_receita_Bernardo_Weber_da_Silva.zip](zips/gold_receita_Bernardo_Weber_da_Silva.zip) |
| Gold — ML | [zips/gold_ml_Bernardo_Weber_da_Silva.zip](zips/gold_ml_Bernardo_Weber_da_Silva.zip) |
| Gold — mapa de calor (+ exportação) | [zips/gold_mapa_calor_Bernardo_Weber_da_Silva.zip](zips/gold_mapa_calor_Bernardo_Weber_da_Silva.zip) |

**Relatório com as respostas às quatro perguntas e a seção de qualidade do dado:** [RELATORIO.md](RELATORIO.md)

O código completo do pipeline está em [`pipeline/`](pipeline/) (oito jobs, `executar_tudo.py` e `_base.py`).

Resultados principais: 64.372 eventos na Bronze, 656 duplicatas descartadas, 1.903 rejeitados (6 motivos), 61.813 válidos, 8.793 sessões; receita bruta R$ 338.523,10, líquida R$ 309.914,60 (573 pedidos).

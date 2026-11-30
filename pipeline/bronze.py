"""Job Bronze: landing (JSON Lines) -> bronze (Parquet).

Autor: Bernardo Weber da Silva

    python pipeline/bronze.py

O que este job faz (R1, R2 e R4):
  * lê a landing/ pelo Spark (s3a://), com SCHEMA EXPLÍCITO (nada de inferência);
  * guarda o dado cru, sem limpar nada: a limpeza é da Silver;
  * acrescenta a PROVENIÊNCIA de cada linha: _source_file (arquivo da landing) e _ingested_at (instante da ingestão);
  * grava em Parquet, particionado por event_name/year/month/day (o dia de COLETA, tirado do caminho da landing);
  * é APPEND-ONLY: só acrescenta. Rodar de novo não duplica: arquivos da landing já ingeridos são pulados.
"""

from __future__ import annotations

from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType, DoubleType, IntegerType, MapType, StringType, StructField, StructType,
)

from comum import (
    camada_existe, caminho, criar_sessao, exigir_camada, glob_eventos, gravar_eventos, ler_eventos, titulo,
)

# Schema explícito da landing (docs/CONTRATO_EVENTO.md).
#  * event_ts fica como TEXTO na Bronze: o dado cru é guardado como chegou; converter para timestamp
#    (e rejeitar o que não converte) é trabalho da Silver.
#  * params é um map<string,string>: as chaves variam de evento para evento; a Silver as transforma em colunas tipadas.
SCHEMA_LANDING = StructType([
    StructField("event_id", StringType()),
    StructField("event_name", StringType()),
    StructField("event_ts", StringType()),
    StructField("user_pseudo_id", StringType()),
    StructField("user_id", StringType()),
    StructField("session_hint", StringType()),
    StructField("page", StructType([
        StructField("location", StringType()),
        StructField("referrer", StringType()),
    ])),
    StructField("traffic", StructType([
        StructField("source", StringType()),
        StructField("medium", StringType()),
        StructField("campaign", StringType()),
    ])),
    StructField("device", StructType([
        StructField("category", StringType()),
        StructField("os", StringType()),
        StructField("browser", StringType()),
    ])),
    StructField("params", MapType(StringType(), StringType())),
    StructField("items", ArrayType(StructType([
        StructField("item_id", StringType()),
        StructField("item_name", StringType()),
        StructField("item_category", StringType()),
        StructField("price", DoubleType()),
        StructField("quantity", IntegerType()),
    ]))),
])

COMANDO_ANTERIOR = "python gerador/gerar_eventos.py"


def main() -> None:
    spark = criar_sessao("bronze")
    exigir_camada(spark, glob_eventos("landing"), COMANDO_ANTERIOR)

    # _source_file: caminho s3a:// do arquivo de origem (coluna oculta _metadata do Spark, sem boto3).
    landing = (
        ler_eventos(spark, "landing", "json", schema=SCHEMA_LANDING)
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )

    total_landing = landing.count()
    novos = landing

    # Append-only e reexecutável: só entram arquivos que a Bronze ainda não viu.
    if camada_existe(spark, glob_eventos("bronze")):
        ja_ingeridos = ler_eventos(spark, "bronze").select("_source_file").distinct()
        novos = landing.join(ja_ingeridos, on="_source_file", how="left_anti")

    bronze = novos.select(
        "event_id", "event_ts", "user_pseudo_id", "user_id", "session_hint",
        "page", "traffic", "device", "params", "items",
        "_source_file", "_ingested_at",
        "event_name", "year", "month", "day",         # colunas de partição (texto), no fim
    )

    n_novos = bronze.count()
    if n_novos:
        gravar_eventos(bronze, "bronze", "append")

    titulo("Bronze")
    print(f"linhas lidas da landing:      {total_landing}")
    print(f"linhas acrescentadas (novas): {n_novos}")
    print(f"linhas na Bronze agora:       {ler_eventos(spark, 'bronze').count()}")
    print(f"destino:                      {caminho('bronze')}/event_name=…/year=…/month=…/day=…")
    spark.stop()


if __name__ == "__main__":
    main()

"""Funções compartilhadas pelos jobs Gold (nome com "_" = não aparece na lista de jobs do explorador).

Autor: Bernardo Weber da Silva

Aqui ficam as definições da seção 5.4 do enunciado que mais de um job usa: canal, plano, página e a
tabela de sessões. Cada job Gold continua sendo um arquivo próprio e executável sozinho (R2).
"""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from comum import caminho, glob_eventos, ler_eventos

COMANDO_SILVER = "python pipeline/silver.py"
TODOS = "(todos)"


def eventos_silver(spark) -> DataFrame:
    """Eventos válidos da Silver (só as pastas event_name=…)."""
    return ler_eventos(spark, "silver")


def pagina(coluna: str = "page_location"):
    """5.4 item 12: caminho de page_location, sem domínio, sem # e sem ?. A raiz vira '/'."""
    caminho_url = F.regexp_extract(F.col(coluna), r"^[a-zA-Z][a-zA-Z0-9+.\-]*://[^/?#]+([^?#]*)", 1)
    return F.when(F.col(coluna).isNull(), F.lit(None)).otherwise(
        F.when(caminho_url == "", F.lit("/")).otherwise(caminho_url))


def plano_do_item(coluna_items: str = "items"):
    """item_id do item de categoria 'plano' (se não houver, o primeiro item)."""
    planos = F.filter(F.col(coluna_items), lambda i: i["item_category"] == "plano")
    return F.coalesce(F.get(planos, F.lit(0))["item_id"], F.get(F.col(coluna_items), F.lit(0))["item_id"])


def sessoes_base(ev: DataFrame) -> DataFrame:
    """Uma linha por sessão com canal, dispositivo e plano (5.4 item 3).

    canal   = "<source> / <medium>" do PRIMEIRO evento da sessão
    plano   = item_id do primeiro select_item da sessão, ou "(nenhum)"
    """
    ordem = Window.partitionBy("session_id").orderBy("event_ts", "event_id")
    primeiro = (ev.withColumn("_n", F.row_number().over(ordem)).filter("_n = 1")
                  .select("session_id", "user_pseudo_id", "user_id",
                          F.concat_ws(" / ", "traffic_source", "traffic_medium").alias("canal"),
                          F.col("device_category").alias("dispositivo"),
                          F.col("event_ts").alias("inicio")))
    sel = (ev.filter("event_name = 'select_item'")
             .withColumn("_n", F.row_number().over(ordem)).filter("_n = 1")
             .select("session_id", plano_do_item().alias("plano")))
    return (primeiro.join(sel, "session_id", "left")
                    .withColumn("plano", F.coalesce("plano", F.lit("(nenhum)"))))


def com_totais(df: DataFrame, *chaves: str) -> DataFrame:
    """Troca os null de um rollup por '(todos)'."""
    for c in chaves:
        df = df.withColumn(c, F.coalesce(F.col(c), F.lit(TODOS)))
    return df


def gravar_gold(df: DataFrame, tabela: str) -> int:
    """Grava gold/<tabela>/ em Parquet (sobrescreve só essa pasta) e devolve o número de linhas."""
    df = df.coalesce(1)
    df.write.mode("overwrite").parquet(caminho(f"gold/{tabela}"))
    return df.sparkSession.read.parquet(caminho(f"gold/{tabela}")).count()

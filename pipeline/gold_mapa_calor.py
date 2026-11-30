"""Job Gold 5/5 — mapa de calor: gold/mapa_calor_cliques e gold/mapa_calor_rolagem.

Autor: Bernardo Weber da Silva

    python pipeline/gold_mapa_calor.py

mapa_calor_cliques: uma linha por (pagina, element_id), só com eventos que têm element_id E page_location.
mapa_calor_rolagem: um marco (0, 25, 50, 75, 90) por linha, na landing (pagina = "/").
Nomes de coluna exatos (R11): o site lê esses nomes.
"""

from __future__ import annotations

from pyspark.sql import Window
from pyspark.sql import functions as F

from _base import COMANDO_SILVER, eventos_silver, gravar_gold, pagina
from comum import criar_sessao, exigir_camada, glob_eventos, titulo

MARCOS = [0, 25, 50, 75, 90]


def mapa_cliques(ev):
    com_pagina = ev.withColumn("pagina", pagina())
    cliques = (com_pagina.filter(F.col("element_id").isNotNull() & F.col("pagina").isNotNull())
                         .groupBy("pagina", "element_id")
                         .agg(F.count("*").alias("cliques"), F.countDistinct("session_id").alias("sessoes")))
    na_pagina = (com_pagina.filter((F.col("event_name") == "page_view") & F.col("pagina").isNotNull())
                           .groupBy("pagina").agg(F.countDistinct("session_id").alias("sessoes_na_pagina")))
    por_pagina = Window.partitionBy("pagina")
    return (cliques.join(na_pagina, "pagina", "left")
                   .withColumn("sessoes_na_pagina", F.coalesce("sessoes_na_pagina", F.lit(0)))
                   .withColumn("taxa_clique", F.round(F.try_divide("sessoes", "sessoes_na_pagina"), 4))
                   .withColumn("intensidade", F.round(F.col("cliques") / F.max("cliques").over(por_pagina), 4))
                   .select("pagina", "element_id", F.col("cliques").cast("long"), F.col("sessoes").cast("long"),
                           F.col("sessoes_na_pagina").cast("long"), "taxa_clique", "intensidade")
                   .orderBy("pagina", F.desc("cliques")))


def mapa_rolagem(ev):
    com_pagina = ev.withColumn("pagina", pagina())
    chegaram_na_landing = (com_pagina.filter((F.col("event_name") == "page_view") & (F.col("pagina") == "/"))
                                     .select("session_id").distinct())
    maximo = (com_pagina.filter((F.col("event_name") == "scroll") & (F.col("pagina") == "/"))
                        .groupBy("session_id").agg(F.max("percent_scrolled").alias("maximo")))
    base = chegaram_na_landing.join(maximo, "session_id", "left").cache()
    topo = base.count()
    linhas = [base.agg(F.lit("/").alias("pagina"), F.lit(m).alias("marco"),
                       (F.lit(topo) if m == 0 else F.sum((F.coalesce("maximo", F.lit(-1)) >= m).cast("int"))).cast("long")
                       .alias("sessoes_que_chegaram")) for m in MARCOS]
    out = linhas[0]
    for l in linhas[1:]:
        out = out.unionByName(l)
    return out.withColumn("marco", F.col("marco").cast("int")) \
              .withColumn("pct_sessoes", F.round(F.try_divide("sessoes_que_chegaram", F.lit(topo)), 4)).orderBy("marco")


def main() -> None:
    spark = criar_sessao("gold_mapa_calor")
    exigir_camada(spark, glob_eventos("silver"), COMANDO_SILVER)
    ev = eventos_silver(spark).cache()
    n1 = gravar_gold(mapa_cliques(ev), "mapa_calor_cliques")
    n2 = gravar_gold(mapa_rolagem(ev), "mapa_calor_rolagem")
    titulo("Gold mapa de calor")
    print(f"gold/mapa_calor_cliques: {n1} linhas\ngold/mapa_calor_rolagem: {n2} linhas")
    spark.read.parquet("s3a://datalake-tracking/gold/mapa_calor_cliques").show(40, truncate=False)
    spark.read.parquet("s3a://datalake-tracking/gold/mapa_calor_rolagem").show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()

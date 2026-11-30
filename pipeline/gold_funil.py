"""Job Gold 1/5 — funil: gold/funil_compra e gold/funil_lead.

Autor: Bernardo Weber da Silva

    python pipeline/gold_funil.py

Definição (5.4 item 4): uma sessão conta numa etapa se teve aquele evento em QUALQUER momento,
sem exigir as etapas anteriores. Conversão sobre a etapa anterior = sessões da etapa ÷ sessões da etapa anterior.
"""

from __future__ import annotations

from pyspark.sql import Window
from pyspark.sql import functions as F

from _base import COMANDO_SILVER, TODOS, eventos_silver, gravar_gold, pagina, sessoes_base
from comum import criar_sessao, exigir_camada, glob_eventos, titulo

ETAPAS = ["view_item_list", "select_item", "add_to_cart", "view_cart", "begin_checkout", "add_payment_info", "purchase"]


def funil_compra(ev, sessoes):
    flags = ev.groupBy("session_id").agg(
        *[F.max((F.col("event_name") == e).cast("int")).alias(e) for e in ETAPAS + ["view_item"]])
    base = flags.join(sessoes.select("session_id", "plano", "canal"), "session_id")

    somas = [F.sum(e).alias(e) for e in ETAPAS + ["view_item"]]
    detalhe = base.groupBy("plano", "canal").agg(*somas)
    total = base.agg(*somas).withColumn("plano", F.lit(TODOS)).withColumn("canal", F.lit(TODOS))
    agregado = detalhe.unionByName(total.select(detalhe.columns))

    longo = agregado.select(
        "plano", "canal",
        F.col("view_item").alias("_view_item"), F.col("select_item").alias("_select_item"),
        F.explode(F.array(*[F.struct(F.lit(i + 1).alias("etapa_ordem"), F.lit(e).alias("etapa"),
                                     F.col(e).cast("long").alias("sessoes"))
                            for i, e in enumerate(ETAPAS)])).alias("x")
    ).select("plano", "canal", "_view_item", "_select_item", "x.*")

    w = Window.partitionBy("plano", "canal").orderBy("etapa_ordem")
    return (longo
            .withColumn("conv_etapa_anterior", F.round(F.try_divide("sessoes", F.lag("sessoes").over(w)), 4))
            .withColumn("conv_topo", F.round(F.try_divide("sessoes", F.first("sessoes").over(w)), 4))
            # view_item é opcional e fica fora da sequência: taxa à parte = sessões com view_item ÷ sessões com select_item
            .withColumn("sessoes_view_item", F.col("_view_item").cast("long"))
            .withColumn("taxa_view_item", F.round(F.try_divide("_view_item", "_select_item"), 4))
            .drop("_view_item", "_select_item")
            .orderBy("plano", "canal", "etapa_ordem"))


def funil_lead(ev, sessoes):
    flags = ev.groupBy("session_id").agg(
        F.max(((F.col("event_name") == "page_view") & (pagina() == "/")).cast("int")).alias("page_view_landing"),
        F.max(((F.col("event_name") == "scroll") & (F.col("percent_scrolled") >= 50)).cast("int")).alias("scroll_50"),
        F.max((F.col("event_name") == "generate_lead").cast("int")).alias("lead"))
    base = flags.join(sessoes.select("session_id", "canal"), "session_id")
    somas = [F.sum("page_view_landing").alias("sessoes_page_view"), F.sum("scroll_50").alias("sessoes_scroll_50"),
             F.sum("lead").alias("sessoes_lead")]
    por_canal = base.groupBy("canal").agg(*somas)
    total = base.agg(*somas).withColumn("canal", F.lit(TODOS)).select(*por_canal.columns)
    out = por_canal.unionByName(total)
    return (out.withColumn("conv_scroll_50", F.round(F.try_divide("sessoes_scroll_50", "sessoes_page_view"), 4))
               .withColumn("conv_lead_sobre_scroll", F.round(F.try_divide("sessoes_lead", "sessoes_scroll_50"), 4))
               .withColumn("conv_lead_topo", F.round(F.try_divide("sessoes_lead", "sessoes_page_view"), 4))
               .orderBy("canal"))


def main() -> None:
    spark = criar_sessao("gold_funil")
    exigir_camada(spark, glob_eventos("silver"), COMANDO_SILVER)
    ev = eventos_silver(spark).cache()
    sessoes = sessoes_base(ev).cache()

    n1 = gravar_gold(funil_compra(ev, sessoes), "funil_compra")
    n2 = gravar_gold(funil_lead(ev, sessoes), "funil_lead")

    titulo("Gold funil")
    print(f"gold/funil_compra: {n1} linhas\ngold/funil_lead:   {n2} linhas")
    spark.read.parquet("s3a://datalake-tracking/gold/funil_compra").filter(f"plano = '{TODOS}'").orderBy("etapa_ordem").show(truncate=False)
    spark.read.parquet("s3a://datalake-tracking/gold/funil_lead").show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()

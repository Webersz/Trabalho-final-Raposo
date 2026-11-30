"""Job Gold 2/5 — engajamento: gold/sessoes, retencao_video, buscas_faq e saidas_downloads.

Autor: Bernardo Weber da Silva

    python pipeline/gold_engajamento.py
"""

from __future__ import annotations

from pyspark.sql import functions as F

from _base import COMANDO_SILVER, eventos_silver, gravar_gold, sessoes_base
from comum import criar_sessao, exigir_camada, glob_eventos, titulo

MARCOS_VIDEO = [10, 25, 50, 75, 100]


def tabela_sessoes(ev, base):
    """Uma linha por sessão: duração, eventos, scroll máximo, maior video_percent, lead, compra, canal, dispositivo."""
    agg = ev.groupBy("session_id").agg(
        F.min("event_ts").alias("inicio"), F.max("event_ts").alias("fim"),
        F.count("*").alias("eventos"),
        F.max("percent_scrolled").alias("scroll_max"),
        F.max("video_percent").alias("video_percent_max"),
        F.max((F.col("event_name") == "generate_lead")).alias("fez_lead"),
        F.max((F.col("event_name") == "purchase")).alias("comprou"))
    return (agg.join(base.select("session_id", "user_pseudo_id", "user_id", "canal", "dispositivo", "plano"), "session_id")
               .withColumn("duracao_seg", F.round(F.col("fim").cast("double") - F.col("inicio").cast("double"), 3))
               .select("session_id", "user_pseudo_id", "user_id", "inicio", "fim", "duracao_seg", "eventos",
                       "scroll_max", "video_percent_max", "fez_lead", "comprou", "canal", "dispositivo", "plano"))


def retencao_video(ev):
    """Das sessões com video_start, quantas chegaram a 10, 25, 50, 75 e 100%."""
    com_start = ev.filter("event_name = 'video_start'").select("session_id").distinct()
    maximo = (ev.filter(F.col("event_name").isin("video_start", "video_progress", "video_complete"))
                .groupBy("session_id").agg(F.max("video_percent").alias("maximo")))
    base = com_start.join(maximo, "session_id", "left")
    total = base.count()
    linhas = [base.agg(F.lit(m).alias("marco_percent"), F.lit(total).alias("sessoes_com_video_start"),
                       F.sum((F.coalesce("maximo", F.lit(0)) >= m).cast("int")).cast("long").alias("sessoes_atingiram"))
              for m in MARCOS_VIDEO]
    out = linhas[0]
    for l in linhas[1:]:
        out = out.unionByName(l)
    return out.withColumn("pct_sessoes", F.round(F.try_divide("sessoes_atingiram", "sessoes_com_video_start"), 4))


def buscas_faq(ev):
    return (ev.filter("event_name = 'site_search'")
              .withColumn("termo", F.lower(F.trim("search_term")))
              .groupBy("termo")
              .agg(F.count("*").alias("total_buscas"),
                   F.sum((F.coalesce("search_results", F.lit(0)) == 0).cast("int")).cast("long").alias("buscas_sem_resultado"))
              .withColumn("pct_sem_resultado", F.round(F.try_divide("buscas_sem_resultado", "total_buscas"), 4))
              .orderBy(F.desc("buscas_sem_resultado"), F.desc("total_buscas")))


def saidas_downloads(ev):
    saidas = (ev.filter((F.col("event_name") == "click") & (F.col("outbound") == True))   # noqa: E712
                .groupBy(F.lit("saida").alias("tipo"), F.col("link_domain").alias("item"))
                .agg(F.count("*").alias("total"), F.countDistinct("session_id").alias("sessoes")))
    downloads = (ev.filter("event_name = 'file_download'")
                   .groupBy(F.lit("download").alias("tipo"), F.col("file_name").alias("item"))
                   .agg(F.count("*").alias("total"), F.countDistinct("session_id").alias("sessoes")))
    return saidas.unionByName(downloads).orderBy("tipo", F.desc("total"))


def main() -> None:
    spark = criar_sessao("gold_engajamento")
    exigir_camada(spark, glob_eventos("silver"), COMANDO_SILVER)
    ev = eventos_silver(spark).cache()
    base = sessoes_base(ev).cache()

    n = {
        "sessoes": gravar_gold(tabela_sessoes(ev, base), "sessoes"),
        "retencao_video": gravar_gold(retencao_video(ev), "retencao_video"),
        "buscas_faq": gravar_gold(buscas_faq(ev), "buscas_faq"),
        "saidas_downloads": gravar_gold(saidas_downloads(ev), "saidas_downloads"),
    }
    titulo("Gold engajamento")
    for tabela, linhas in n.items():
        print(f"gold/{tabela}: {linhas} linhas")
    for tabela in ("retencao_video", "buscas_faq", "saidas_downloads"):
        spark.read.parquet(f"s3a://datalake-tracking/gold/{tabela}").show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()

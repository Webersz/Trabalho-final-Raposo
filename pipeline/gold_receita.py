"""Job Gold 3/5 — receita e aquisição: receita_diaria, taxa_reembolso, adesao_order_bump e lead_para_compra.

Autor: Bernardo Weber da Silva

    python pipeline/gold_receita.py

Definições (5.4): receita bruta = soma do value dos purchase válidos; reembolsada = soma do value dos refund válidos,
atribuída à compra pelo transaction_id; líquida = bruta − reembolsada; ticket médio = bruta ÷ pedidos.
Datas em UTC. Canal da compra = canal da sessão em que ela aconteceu. Plano da compra = item de categoria 'plano'.
"""

from __future__ import annotations

from pyspark.sql import Window
from pyspark.sql import functions as F

from _base import COMANDO_SILVER, TODOS, com_totais, eventos_silver, gravar_gold, plano_do_item, sessoes_base
from comum import criar_sessao, exigir_camada, glob_eventos, titulo


def pedidos(ev, base):
    """Uma linha por compra válida, com plano, canal, bump e o quanto foi reembolsado."""
    compras = (ev.filter("event_name = 'purchase'")
                 .select("event_id", "session_id", "transaction_id", "event_ts", "value",
                         plano_do_item().alias("plano"),
                         F.exists("items", lambda i: i["item_id"] == "BUMP-MENTORIA").alias("com_bump"),
                         F.to_date("event_ts").alias("data_compra")))
    reembolsos = (ev.filter("event_name = 'refund'")
                    .groupBy("transaction_id").agg(F.sum("value").alias("valor_reembolsado")))
    return (compras.join(base.select("session_id", "canal"), "session_id", "left")
                   .join(reembolsos, "transaction_id", "left")
                   .withColumn("tem_reembolso", F.col("valor_reembolsado").isNotNull())
                   .withColumn("valor_reembolsado", F.coalesce("valor_reembolsado", F.lit(0.0))))


def receita_diaria(p):
    return (p.groupBy("data_compra", "plano", "canal")
             .agg(F.round(F.sum("value"), 2).alias("receita_bruta"),
                  F.round(F.sum("valor_reembolsado"), 2).alias("receita_reembolsada"),
                  F.count("*").alias("pedidos"))
             .withColumn("receita_liquida", F.round(F.col("receita_bruta") - F.col("receita_reembolsada"), 2))
             .withColumn("ticket_medio", F.round(F.try_divide("receita_bruta", "pedidos"), 2))
             .select("data_compra", "plano", "canal", "receita_bruta", "receita_reembolsada", "receita_liquida",
                     "pedidos", "ticket_medio")
             .orderBy("data_compra", "plano", "canal"))


def taxa_reembolso(p):
    r = (p.rollup("plano", "canal")
          .agg(F.count("*").alias("pedidos"), F.sum(F.col("tem_reembolso").cast("int")).cast("long").alias("pedidos_com_reembolso"),
               F.round(F.sum("value"), 2).alias("receita_bruta"), F.round(F.sum("valor_reembolsado"), 2).alias("receita_reembolsada")))
    return (com_totais(r, "plano", "canal")
            .withColumn("taxa_reembolso", F.round(F.try_divide("pedidos_com_reembolso", "pedidos"), 4))
            .orderBy("plano", "canal"))


def adesao_order_bump(p):
    r = p.rollup("plano").agg(F.count("*").alias("compras"), F.sum(F.col("com_bump").cast("int")).cast("long").alias("compras_com_bump"))
    return (com_totais(r, "plano")
            .withColumn("pct_com_bump", F.round(F.try_divide("compras_com_bump", "compras"), 4))
            .orderBy("plano"))


def lead_para_compra(ev, base):
    """5.4 item 5 e 9: pessoa = user_id resolvido (senão user_pseudo_id); primeiro lead e primeira compra ESTRITAMENTE depois."""
    pessoa = F.coalesce("user_id", "user_pseudo_id").alias("pessoa")
    ordem = Window.partitionBy("pessoa").orderBy("event_ts", "event_id")
    lead = (ev.filter("event_name = 'generate_lead'")
              .select(pessoa, "session_id", "event_ts", "event_id")
              .withColumn("_n", F.row_number().over(ordem)).filter("_n = 1")
              .join(base.select("session_id", "canal"), "session_id")
              .select("pessoa", F.col("event_ts").alias("lead_ts"), F.col("canal").alias("canal_lead")))
    compras = ev.filter("event_name = 'purchase'").select(pessoa, F.col("event_ts").alias("compra_ts"))
    depois = (lead.join(compras, "pessoa").filter("compra_ts > lead_ts")
                  .groupBy("pessoa").agg(F.min("compra_ts").alias("compra_ts")))
    base_l = (lead.join(depois, "pessoa", "left")
                  .withColumn("dias", (F.col("compra_ts").cast("double") - F.col("lead_ts").cast("double")) / 86400))
    r = (base_l.rollup("canal_lead")
               .agg(F.count("*").alias("leads"),
                    F.sum(F.col("compra_ts").isNotNull().cast("int")).cast("long").alias("compraram_depois"),
                    F.expr("percentile_approx(dias, 0.5)").alias("mediana_dias")))
    return (com_totais(r, "canal_lead")
            .withColumn("taxa_lead_para_compra", F.round(F.try_divide("compraram_depois", "leads"), 4))
            .withColumn("mediana_dias", F.round("mediana_dias", 4))
            .orderBy("canal_lead"))


def main() -> None:
    spark = criar_sessao("gold_receita")
    exigir_camada(spark, glob_eventos("silver"), COMANDO_SILVER)
    ev = eventos_silver(spark).cache()
    base = sessoes_base(ev).cache()
    p = pedidos(ev, base).cache()

    n = {
        "receita_diaria": gravar_gold(receita_diaria(p), "receita_diaria"),
        "taxa_reembolso": gravar_gold(taxa_reembolso(p), "taxa_reembolso"),
        "adesao_order_bump": gravar_gold(adesao_order_bump(p), "adesao_order_bump"),
        "lead_para_compra": gravar_gold(lead_para_compra(ev, base), "lead_para_compra"),
    }
    titulo("Gold receita e aquisição")
    for tabela, linhas in n.items():
        print(f"gold/{tabela}: {linhas} linhas")
    tot = p.agg(F.round(F.sum("value"), 2).alias("bruta"), F.round(F.sum("valor_reembolsado"), 2).alias("reembolsada"),
                F.count("*").alias("pedidos")).first()
    print(f"receita bruta {tot['bruta']} | reembolsada {tot['reembolsada']} | líquida {round(tot['bruta'] - tot['reembolsada'], 2)} | pedidos {tot['pedidos']}")
    for tabela in ("taxa_reembolso", "adesao_order_bump", "lead_para_compra"):
        spark.read.parquet(f"s3a://datalake-tracking/gold/{tabela}").show(30, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()

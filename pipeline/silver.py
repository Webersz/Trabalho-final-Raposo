"""Job Silver: bronze -> silver (dado limpo, tipado, com sessões e identidades resolvidas).

Autor: Bernardo Weber da Silva

    python pipeline/silver.py

Saídas (todas em Parquet, s3a://datalake-tracking/silver/):
    event_name=…/year=…/month=…/day=…   eventos válidos, sem duplicatas, com colunas tipadas, session_id e user_id resolvido
    itens/year=…/month=…/day=…          items[] explodido: uma linha por item por evento (R10)
    eventos_rejeitados/                 o que falhou na validação, com a coluna motivo_rejeicao (R7)

Requisitos: R5 (deduplicação), R6 (params tipados), R7 (validação com motivo), R8 (sessões, sem session_hint),
R9 (identity stitching) e R10 (itens).
"""

from __future__ import annotations

from pyspark.sql import Window
from pyspark.sql import functions as F

from comum import (
    apagar_camada, caminho, criar_sessao, exigir_camada, glob_eventos, gravar_eventos, ler_eventos, titulo,
)

EVENTOS_DO_CATALOGO = [
    "page_view", "scroll", "click", "site_search",
    "video_start", "video_progress", "video_complete", "file_download",
    "view_item_list", "select_item", "view_item", "add_to_cart", "remove_from_cart",
    "view_cart", "begin_checkout", "add_shipping_info", "add_payment_info",
    "purchase", "refund",
    "generate_lead", "sign_up", "login",
]
MARCOS_SCROLL = [25, 50, 75, 90]
MARCOS_VIDEO = [0, 10, 25, 50, 75, 100]
PAUSA_SESSAO_SEG = 30 * 60          # R8: mais de 30 minutos sem evento abre uma sessão nova

# motivos de rejeição (R7), na ordem em que são testados: o primeiro que casar é o motivo gravado
M_CATALOGO = "evento fora do catálogo"
M_TIMESTAMP = "timestamp ausente ou futuro"
M_SEM_ID = "transação sem id"
M_VALOR = "valor monetário inválido"
M_MARCO = "marco fora do padrão"
M_REEMBOLSO = "reembolso sem compra"
M_SEM_EVENT_ID = "evento sem event_id"     # regra extra (justificada no relatório): sem id não dá para deduplicar

# params (map<string,string>) -> colunas tipadas (R6). Tipos: texto, inteiro, decimal, booleano.
PARAMS_TEXTO = [
    "page_title", "link_url", "link_domain", "link_text", "link_id",
    "search_term", "search_area",
    "video_title", "video_provider",
    "file_name", "file_extension",
    "item_list_id", "item_list_name",
    "currency", "payment_type", "coupon", "transaction_id", "shipping_tier", "reason",
    "lead_source", "method", "element_id",
]
PARAMS_INTEIRO = ["search_results", "percent_scrolled", "video_percent", "video_duration"]
PARAMS_DECIMAL = ["value", "tax", "shipping", "video_current_time"]
PARAMS_BOOLEANO = ["outbound"]


def extrair_colunas(df):
    """Achata page/traffic/device e transforma as chaves de params em colunas tipadas.

    O modo ANSI do Spark 4 daria erro num texto que não é número: por isso `try_cast`, que devolve null."""
    p = F.col("params")
    colunas = [F.col(c) for c in (
        "event_id", "event_name", "user_pseudo_id", "user_id", "session_hint",
        "_source_file", "_ingested_at", "year", "month", "day", "items")]
    colunas += [
        F.col("event_ts").alias("event_ts_original"),
        F.col("event_ts").try_cast("timestamp").alias("event_ts"),
        F.col("page.location").alias("page_location"),
        F.col("page.referrer").alias("page_referrer"),
        F.col("traffic.source").alias("traffic_source"),
        F.col("traffic.medium").alias("traffic_medium"),
        F.col("traffic.campaign").alias("traffic_campaign"),
        F.col("device.category").alias("device_category"),
        F.col("device.os").alias("device_os"),
        F.col("device.browser").alias("device_browser"),
        p["value"].isNotNull().alias("_tem_value"),
    ]
    colunas += [p[k].alias(k) for k in PARAMS_TEXTO]
    colunas += [p[k].try_cast("int").alias(k) for k in PARAMS_INTEIRO]
    colunas += [p[k].try_cast("double").alias(k) for k in PARAMS_DECIMAL]
    colunas += [p[k].try_cast("boolean").alias(k) for k in PARAMS_BOOLEANO]
    return df.select(*colunas)


def main() -> None:
    spark = criar_sessao("silver")
    exigir_camada(spark, glob_eventos("bronze"), "python pipeline/bronze.py")

    bronze = ler_eventos(spark, "bronze")
    n_bronze = bronze.count()

    # ---------------------------------------------------------------- R5: deduplicação por event_id
    # Cópias do mesmo event_id (reenvio de lote): fica a primeira ingerida (menor _ingested_at, depois _source_file).
    # Sem event_id não há como deduplicar: essas linhas passam direto e são rejeitadas mais adiante.
    com_id = bronze.filter(F.col("event_id").isNotNull())
    sem_id_evento = bronze.filter(F.col("event_id").isNull())
    janela_dup = Window.partitionBy("event_id").orderBy("_ingested_at", "_source_file")
    dedup = (com_id.withColumn("_ordem", F.row_number().over(janela_dup))
                   .filter("_ordem = 1").drop("_ordem")
                   .unionByName(sem_id_evento))
    tipado = extrair_colunas(dedup).cache()
    n_dedup = tipado.count()
    n_duplicatas = n_bronze - n_dedup

    # ---------------------------------------------------------------- R7: regras de validação (1ª e 5ª colunas da tabela do enunciado)
    e = F.col("event_name")
    tem_ts_valido = F.col("event_ts").isNotNull() & (F.col("event_ts") <= F.col("_ingested_at"))
    transacao = e.isin("purchase", "refund")
    sem_id = transacao & (F.col("transaction_id").isNull() | (F.trim(F.col("transaction_id")) == ""))
    brl = F.coalesce(F.col("currency") == "BRL", F.lit(False))
    valor_ruim = F.col("_tem_value") & (F.col("value").isNull() | (F.col("value") < 0) | ~brl)
    marco_scroll = (e == "scroll") & ~F.coalesce(F.col("percent_scrolled").isin(MARCOS_SCROLL), F.lit(False))
    marco_video = e.isin("video_start", "video_progress", "video_complete") & \
        ~F.coalesce(F.col("video_percent").isin(MARCOS_VIDEO), F.lit(False))

    motivo_basico = (
        F.when(F.col("event_id").isNull(), F.lit(M_SEM_EVENT_ID))
         .when(e.isNull() | ~e.isin(EVENTOS_DO_CATALOGO), F.lit(M_CATALOGO))
         .when(~tem_ts_valido, F.lit(M_TIMESTAMP))
         .when(sem_id, F.lit(M_SEM_ID))
         .when(valor_ruim, F.lit(M_VALOR))
         .when(marco_scroll | marco_video, F.lit(M_MARCO))
    )
    avaliado = tipado.withColumn("motivo_rejeicao", motivo_basico)

    # 6ª regra: reembolso cujo transaction_id não existe em nenhuma compra VÁLIDA (já passou nas cinco regras acima).
    compras_validas = (avaliado.filter((F.col("event_name") == "purchase") & F.col("motivo_rejeicao").isNull())
                               .select(F.col("transaction_id").alias("_tx_compra")).distinct())
    avaliado = (avaliado.join(F.broadcast(compras_validas), F.col("transaction_id") == F.col("_tx_compra"), "left")
                        .withColumn("motivo_rejeicao",
                                    F.when(F.col("motivo_rejeicao").isNotNull(), F.col("motivo_rejeicao"))
                                     .when((F.col("event_name") == "refund") & F.col("_tx_compra").isNull(), F.lit(M_REEMBOLSO)))
                        .drop("_tx_compra", "_tem_value"))
    avaliado = avaliado.cache()

    rejeitados = avaliado.filter(F.col("motivo_rejeicao").isNotNull())
    validos = avaliado.filter(F.col("motivo_rejeicao").isNull()).drop("motivo_rejeicao")

    # ---------------------------------------------------------------- R8: sessionização própria (sem session_hint)
    por_visitante = Window.partitionBy("user_pseudo_id").orderBy("event_ts", "event_id")
    segundos_desde_anterior = F.col("event_ts").cast("double") - F.lag("event_ts").over(por_visitante).cast("double")
    nova_sessao = F.when(segundos_desde_anterior.isNull() | (segundos_desde_anterior > PAUSA_SESSAO_SEG), 1).otherwise(0)
    validos = (validos.withColumn("_nova", nova_sessao)
                      .withColumn("_n_sessao", F.sum("_nova").over(por_visitante.rowsBetween(Window.unboundedPreceding, Window.currentRow)))
                      .withColumn("session_id", F.concat_ws("-", F.col("user_pseudo_id"), F.col("_n_sessao").cast("string")))
                      .drop("_nova", "_n_sessao"))

    # ---------------------------------------------------------------- R9: identity stitching
    # O user_id do primeiro login/cadastro do navegador vale para TODOS os eventos dele, inclusive os anteriores.
    todo_o_visitante = Window.partitionBy("user_pseudo_id").orderBy("event_ts", "event_id") \
        .rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
    validos = (validos.withColumnRenamed("user_id", "user_id_original")
                      .withColumn("user_id", F.first("user_id_original", ignorenulls=True).over(todo_o_visitante)))

    colunas_silver = [c for c in validos.columns if c not in ("event_name", "year", "month", "day")]
    ordem_silver = ["event_id", "event_ts", "event_ts_original", "user_pseudo_id", "user_id", "user_id_original",
                    "session_id"] + [c for c in colunas_silver if c not in (
                        "event_id", "event_ts", "event_ts_original", "user_pseudo_id", "user_id", "user_id_original",
                        "session_id", "session_hint")] + ["session_hint", "event_name", "year", "month", "day"]
    validos = validos.select(*ordem_silver).cache()

    # ---------------------------------------------------------------- R10: itens explodidos
    itens = (validos.filter(F.size("items") > 0)
                    .select("event_id", "event_name", "event_ts", "session_id", "user_pseudo_id", "user_id",
                            "transaction_id", "year", "month", "day", F.posexplode("items").alias("item_pos", "item"))
                    .select("event_id", "event_name", "event_ts", "session_id", "user_pseudo_id", "user_id",
                            "transaction_id", "item_pos",
                            F.col("item.item_id").alias("item_id"), F.col("item.item_name").alias("item_name"),
                            F.col("item.item_category").alias("item_category"), F.col("item.price").alias("price"),
                            F.col("item.quantity").alias("quantity"), "year", "month", "day"))

    # ---------------------------------------------------------------- gravação
    apagar_camada(spark, "silver")          # recomeça do zero: a Silver é sempre reconstruída a partir da Bronze
    gravar_eventos(validos, "silver", "overwrite")
    (itens.write.mode("overwrite").option("partitionOverwriteMode", "dynamic")
          .partitionBy("year", "month", "day").parquet(caminho("silver/itens")))
    (rejeitados.drop("items").coalesce(1).write.mode("overwrite").parquet(caminho("silver/eventos_rejeitados")))

    # ---------------------------------------------------------------- resumo (vira número no relatório)
    n_validos = validos.count()
    n_rejeitados = rejeitados.count()
    titulo("Silver")
    print(f"eventos na Bronze:                  {n_bronze}")
    print(f"duplicatas descartadas (R5):        {n_duplicatas}")
    print(f"eventos únicos:                     {n_dedup}")
    print(f"  rejeitados (R7):                  {n_rejeitados}")
    for linha in rejeitados.groupBy("motivo_rejeicao").count().orderBy(F.desc("count")).collect():
        print(f"      {linha['motivo_rejeicao']:<32} {linha['count']}")
    print(f"  válidos na Silver:                {n_validos}")
    print(f"sessões (R8):                       {validos.select('session_id').distinct().count()}")
    stitching = validos.filter(F.col("user_id").isNotNull() & F.col("user_id_original").isNull()).count()
    print(f"eventos que ganharam user_id (R9):  {stitching}")
    print(f"linhas em silver/itens (R10):       {itens.count()}")
    print(f"destino:                            {caminho('silver')}/")
    spark.stop()


if __name__ == "__main__":
    main()

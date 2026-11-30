"""Job Gold 4/5 — machine learning: propensao_sessao, metricas_modelo e segmentos_visitantes.

Autor: Bernardo Weber da Silva

    python pipeline/gold_ml.py

Propensão de compra por sessão (classificação, Spark ML) SEM vazamento de informação: as features só olham o
comportamento na LANDING (página "/") ANTES do primeiro add_to_cart da sessão. Nada de view_cart, begin_checkout,
add_payment_info, purchase, refund, login ou sign_up (esses eventos já revelam a compra ou só acontecem depois dela).
Segmentos: K-Means sobre o perfil de cada visitante (user_pseudo_id), com o K escolhido pela silhueta.
"""

from __future__ import annotations

from pyspark.ml import Pipeline
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import BinaryClassificationEvaluator, ClusteringEvaluator
from pyspark.ml.feature import OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from _base import COMANDO_SILVER, eventos_silver, gravar_gold, pagina, sessoes_base
from comum import criar_sessao, exigir_camada, glob_eventos, titulo

SEMENTE = 42
# eventos que NÃO podem alimentar o modelo (do carrinho em diante, pós-compra e identificação)
EVENTOS_PROIBIDOS = ["add_to_cart", "remove_from_cart", "view_cart", "begin_checkout", "add_shipping_info",
                     "add_payment_info", "purchase", "refund", "login", "sign_up"]
FEATURES_NUMERICAS = [
    "pre_eventos", "pre_page_views", "pre_scroll_max", "pre_video_percent_max", "pre_iniciou_video",
    "pre_viu_planos", "pre_selecionou_plano", "pre_abriu_detalhe", "pre_buscas", "pre_baixou_ementa",
    "pre_cliques", "pre_fez_lead", "pre_duracao_seg",
]
FEATURES_CATEGORICAS = ["pre_plano", "canal", "dispositivo"]


def features_da_sessao(spark, ev, base):
    """Uma linha por sessão (todas as da Silver): features pré-carrinho + rótulo `comprou`."""
    primeiro_carrinho = (ev.filter("event_name = 'add_to_cart'").groupBy("session_id")
                           .agg(F.min("event_ts").alias("ts_carrinho")))
    rotulo = (ev.groupBy("session_id")
                .agg(F.max((F.col("event_name") == "purchase").cast("int")).alias("comprou")))
    # só o que a empresa sabe ANTES de o visitante pôr um plano no carrinho, na landing
    pre = (ev.join(primeiro_carrinho, "session_id", "left")
             .filter((pagina() == "/")
                     & ~F.col("event_name").isin(EVENTOS_PROIBIDOS)
                     & (F.col("ts_carrinho").isNull() | (F.col("event_ts") < F.col("ts_carrinho")))))
    e = F.col("event_name")
    agg = pre.groupBy("session_id").agg(
        F.count("*").alias("pre_eventos"),
        F.sum((e == "page_view").cast("int")).alias("pre_page_views"),
        F.max(F.coalesce("percent_scrolled", F.lit(0))).alias("pre_scroll_max"),
        F.max(F.coalesce("video_percent", F.lit(0))).alias("pre_video_percent_max"),
        F.max((e == "video_start").cast("int")).alias("pre_iniciou_video"),
        F.max((e == "view_item_list").cast("int")).alias("pre_viu_planos"),
        F.max((e == "select_item").cast("int")).alias("pre_selecionou_plano"),
        F.max((e == "view_item").cast("int")).alias("pre_abriu_detalhe"),
        F.sum((e == "site_search").cast("int")).alias("pre_buscas"),
        F.max((e == "file_download").cast("int")).alias("pre_baixou_ementa"),
        F.sum((e == "click").cast("int")).alias("pre_cliques"),
        F.max((e == "generate_lead").cast("int")).alias("pre_fez_lead"),
        (F.max("event_ts").cast("double") - F.min("event_ts").cast("double")).alias("pre_duracao_seg"),
        F.first(F.when(e == "select_item", F.get(F.col("items"), F.lit(0))["item_id"]), ignorenulls=True).alias("pre_plano"))
    df = (base.select("session_id", "user_pseudo_id", "canal", "dispositivo")
              .join(rotulo, "session_id").join(agg, "session_id", "left"))
    df = df.fillna(0, subset=FEATURES_NUMERICAS).fillna("(nenhum)", subset=["pre_plano"])
    return df.withColumn("label", F.col("comprou").cast("double"))


def metricas(pred, limiar):
    """F1, precisão e recall da classe positiva (sessão com compra), no limiar dado."""
    p = pred.withColumn("prev", (F.col("prob") >= limiar).cast("int"))
    r = p.agg(F.sum(((F.col("prev") == 1) & (F.col("comprou") == 1)).cast("int")).alias("tp"),
              F.sum(((F.col("prev") == 1) & (F.col("comprou") == 0)).cast("int")).alias("fp"),
              F.sum(((F.col("prev") == 0) & (F.col("comprou") == 1)).cast("int")).alias("fn"),
              F.sum(((F.col("prev") == 0) & (F.col("comprou") == 0)).cast("int")).alias("tn")).first()
    tp, fp, fn, tn = (r[c] or 0 for c in ("tp", "fp", "fn", "tn"))
    precisao = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precisao * recall / (precisao + recall) if precisao + recall else 0.0
    return {"f1": f1, "precisao": precisao, "recall": recall, "acuracia": (tp + tn) / max(tp + fp + fn + tn, 1)}


def propensao(spark, ev, base):
    df = features_da_sessao(spark, ev, base)
    # divisão determinística (não depende da ordem das linhas): 60% treino, 20% validação, 20% teste
    bucket = F.abs(F.hash("session_id", F.lit(SEMENTE))) % 100
    df = df.withColumn("particao", F.when(bucket < 60, "treino").when(bucket < 80, "validacao").otherwise("teste")).cache()
    treino, validacao, teste = (df.filter(F.col("particao") == p) for p in ("treino", "validacao", "teste"))

    # compradores são raros (~6%): pesa a classe positiva para o modelo não aprender "ninguém compra"
    n_pos = treino.filter("label = 1").count()
    n_neg = treino.filter("label = 0").count()
    peso_pos = n_neg / max(n_pos, 1)
    treino = treino.withColumn("peso", F.when(F.col("label") == 1, F.lit(peso_pos)).otherwise(F.lit(1.0)))

    etapas = [StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep") for c in FEATURES_CATEGORICAS]
    etapas.append(OneHotEncoder(inputCols=[f"{c}_idx" for c in FEATURES_CATEGORICAS],
                                outputCols=[f"{c}_oh" for c in FEATURES_CATEGORICAS], handleInvalid="keep"))
    etapas.append(VectorAssembler(inputCols=FEATURES_NUMERICAS + [f"{c}_oh" for c in FEATURES_CATEGORICAS],
                                  outputCol="features", handleInvalid="keep"))
    etapas.append(RandomForestClassifier(labelCol="label", featuresCol="features", weightCol="peso", numTrees=200,
                                         maxDepth=6, minInstancesPerNode=5, seed=SEMENTE))
    modelo = Pipeline(stages=etapas).fit(treino)

    prever = lambda d: (modelo.transform(d).withColumn("prob", vector_to_array("probability")[1])
                                .select("session_id", "user_pseudo_id", "canal", "dispositivo", "comprou", "label",
                                        "particao", "prob").cache())
    pred_val, pred_teste = prever(validacao), prever(teste)

    # limiar que maximiza o F1 na VALIDAÇÃO (o teste só serve para medir, nunca para escolher nada)
    limiares = [i / 100 for i in range(5, 96, 5)]
    limiar = max(limiares, key=lambda t: metricas(pred_val, t)["f1"])
    auc = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="prob", metricName="areaUnderROC").evaluate(pred_teste)
    m = metricas(pred_teste, limiar)

    todas = prever(df).withColumn("previsto_compra", F.col("prob") >= limiar) \
        .withColumn("prob_compra", F.round("prob", 6)).drop("prob", "label")
    teste_n = pred_teste.count()
    teste_pos = pred_teste.filter("comprou = 1").count()
    tabela_metricas = spark.createDataFrame([(
        "RandomForestClassifier(numTrees=200, maxDepth=6, classes ponderadas)", float(auc), float(m["f1"]),
        float(m["precisao"]), float(m["recall"]), float(m["acuracia"]), float(limiar),
        int(treino.count()), int(validacao.count()), int(teste_n), int(teste_pos),
        ", ".join(FEATURES_NUMERICAS + FEATURES_CATEGORICAS),
        "só landing, antes do primeiro add_to_cart; sem eventos de carrinho/checkout/pós-compra",
    )], "modelo string, auc double, f1 double, precisao double, recall double, acuracia double, limiar double, "
        "sessoes_treino long, sessoes_validacao long, sessoes_teste long, compradoras_teste long, features string, "
        "regra_anti_vazamento string")
    return todas, tabela_metricas


def segmentos(spark, ev, base):
    """K-Means sobre o perfil do visitante (user_pseudo_id); o K (2 a 6) é o de maior silhueta."""
    por_sessao = (ev.groupBy("session_id")
                    .agg(F.count("*").alias("eventos"), F.max(F.coalesce("percent_scrolled", F.lit(0))).alias("scroll"),
                         F.max(F.coalesce("video_percent", F.lit(0))).alias("video"),
                         F.max((F.col("event_name") == "generate_lead").cast("int")).alias("lead"),
                         F.sum((F.col("event_name") == "purchase").cast("int")).alias("compras")))
    visitantes = (base.select("session_id", "user_pseudo_id", "user_id").join(por_sessao, "session_id")
                      .groupBy("user_pseudo_id")
                      .agg(F.first("user_id", ignorenulls=True).alias("user_id"),
                           F.count("*").alias("sessoes"), F.sum("eventos").alias("eventos"),
                           F.max("scroll").alias("scroll_max"), F.max("video").alias("video_percent_max"),
                           F.max("lead").alias("fez_lead"), F.sum("compras").alias("compras"))
                      .withColumn("eventos_por_sessao", F.round(F.col("eventos") / F.col("sessoes"), 2))).cache()
    cols = ["sessoes", "eventos_por_sessao", "scroll_max", "video_percent_max", "fez_lead", "compras"]
    vetor = VectorAssembler(inputCols=cols, outputCol="bruto").transform(visitantes)
    escalado = StandardScaler(inputCol="bruto", outputCol="features", withMean=True, withStd=True).fit(vetor).transform(vetor).cache()

    melhor, melhor_sil, silhuetas = None, -2.0, {}
    for k in range(2, 7):
        mod = KMeans(k=k, seed=SEMENTE, featuresCol="features", maxIter=50).fit(escalado)
        sil = ClusteringEvaluator(featuresCol="features", metricName="silhouette").evaluate(mod.transform(escalado))
        silhuetas[k] = sil
        if sil > melhor_sil:
            melhor, melhor_sil = mod, sil
    print("silhueta por K:", {k: round(v, 4) for k, v in silhuetas.items()}, "→ K =", melhor.getK())

    grupos = melhor.transform(escalado).withColumnRenamed("prediction", "segmento").drop("bruto", "features")
    perfil = (grupos.groupBy("segmento")
                    .agg(F.count("*").alias("visitantes"),
                         *[F.round(F.avg(c), 3).alias(f"media_{c}") for c in cols])
                    .withColumn("pct_visitantes", F.round(F.col("visitantes") / F.lit(grupos.count()), 4)))
    # cada visitante leva também o perfil médio do seu grupo
    perfil_pref = perfil.select("segmento", *[F.col(c).alias(f"perfil_{c}") for c in perfil.columns if c != "segmento"])
    out = grupos.join(perfil_pref, "segmento").select("user_pseudo_id", "user_id", "segmento", *cols,
                                                        *[c for c in perfil_pref.columns if c != "segmento"])
    return out, perfil.orderBy("segmento"), melhor.getK(), melhor_sil


def main() -> None:
    spark = criar_sessao("gold_ml")
    exigir_camada(spark, glob_eventos("silver"), COMANDO_SILVER)
    ev = eventos_silver(spark).cache()
    base = sessoes_base(ev).cache()

    prop, met = propensao(spark, ev, base)
    seg, perfil, k, sil = segmentos(spark, ev, base)
    n = {"propensao_sessao": gravar_gold(prop, "propensao_sessao"),
         "metricas_modelo": gravar_gold(met, "metricas_modelo"),
         "segmentos_visitantes": gravar_gold(seg, "segmentos_visitantes"),
         "segmentos_perfil": gravar_gold(perfil, "segmentos_perfil")}

    titulo("Gold ML")
    for tabela, linhas in n.items():
        print(f"gold/{tabela}: {linhas} linhas")
    spark.read.parquet("s3a://datalake-tracking/gold/metricas_modelo").show(vertical=True, truncate=False)
    spark.read.parquet("s3a://datalake-tracking/gold/segmentos_perfil").show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()

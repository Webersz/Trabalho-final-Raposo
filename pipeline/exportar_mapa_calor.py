"""Job de exportação (R11): gold/mapa_calor_* -> site/mapa_calor.js.

Autor: Bernardo Weber da Silva

    python pipeline/exportar_mapa_calor.py

Lê as duas tabelas pelo Spark (R1) e só no fim grava o arquivo local que o site carrega.
As tabelas têm poucas dezenas de linhas: por isso collect() é seguro aqui (nunca faça isso com Bronze/Silver).
"""

from __future__ import annotations

import json
from datetime import datetime, timezone

from comum import arquivo_do_projeto, caminho, criar_sessao, exigir_camada, titulo


def main() -> None:
    spark = criar_sessao("exportar_mapa_calor")
    for tabela in ("mapa_calor_cliques", "mapa_calor_rolagem"):
        exigir_camada(spark, f"gold/{tabela}", "python pipeline/gold_mapa_calor.py")

    cliques = [l.asDict() for l in spark.read.parquet(caminho("gold/mapa_calor_cliques")).collect()]
    rolagem = [l.asDict() for l in spark.read.parquet(caminho("gold/mapa_calor_rolagem")).collect()]
    agora = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    dados = {"gerado_em": agora, "cliques": cliques, "rolagem": rolagem}

    destino = arquivo_do_projeto("site/mapa_calor.js")
    texto = json.dumps(dados, ensure_ascii=False, default=float)
    destino.write_text("window.MAPA_CALOR = " + texto + ";\n", encoding="utf-8")

    titulo("Exportação do mapa de calor")
    print(f"{destino}: {len(cliques)} linhas de cliques, {len(rolagem)} marcos de rolagem (gerado em {agora})")
    spark.stop()


if __name__ == "__main__":
    main()

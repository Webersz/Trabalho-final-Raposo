"""R3 — roda os oito jobs em sequência, do zero. NÃO gera dados: parte da landing que já existe.

Autor: Bernardo Weber da Silva

    python pipeline/executar_tudo.py                 # reconstrói bronze → silver → 5 golds → exportação
    python pipeline/executar_tudo.py --recomecar     # antes, apaga bronze/, silver/ e gold/ (reconstrução total)

Para no primeiro job que falhar e mostra as últimas linhas do log dele.
"""

from __future__ import annotations

import subprocess
import sys
import time
from pathlib import Path

PASTA = Path(__file__).resolve().parent
JOBS = ["bronze", "silver", "gold_funil", "gold_engajamento", "gold_receita", "gold_ml", "gold_mapa_calor",
        "exportar_mapa_calor"]


def recomecar() -> None:
    sys.path.insert(0, str(PASTA))
    from comum import apagar_camada, criar_sessao
    spark = criar_sessao("recomecar")
    for camada in ("bronze", "silver", "gold"):
        print(f"apagando {camada}/ …", "ok" if apagar_camada(spark, camada) else "(já estava vazia)")
    spark.stop()


def main() -> int:
    if "--recomecar" in sys.argv:
        recomecar()
    inicio = time.time()
    for i, job in enumerate(JOBS, 1):
        print(f">>> [{i}/{len(JOBS)}] {job}", flush=True)
        t0 = time.time()
        proc = subprocess.run([sys.executable, "-u", str(PASTA / f"{job}.py")], capture_output=True, text=True)
        saida = [l for l in proc.stdout.splitlines() if l.strip()]
        if proc.returncode != 0:
            print(f"<<< {job} FALHOU (código {proc.returncode})")
            print("\n".join((saida + proc.stderr.splitlines())[-25:]))
            return proc.returncode
        print(f"<<< {job} ok em {time.time() - t0:.0f}s", flush=True)
    print(f"\nPipeline completo em {time.time() - inicio:.0f}s")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

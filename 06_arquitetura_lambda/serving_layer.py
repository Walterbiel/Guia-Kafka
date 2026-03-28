"""
serving_layer.py — Camada de Serviço (Arquitetura Lambda)
──────────────────────────────────────────────────────────
A Serving Layer combina os resultados da Batch Layer e da Speed Layer
para responder às consultas dos usuários/sistemas.

Lógica de combinação:
  Para cada consulta, a resposta é:
    dados_batch (completos, mas atrasados)
    + dados_speed (recentes, mas parciais)
    = resposta completa e atualizada

Exemplo:
  A Batch Layer calculou as vendas até 23:00
  A Speed Layer tem as vendas das últimas 5 minutos
  → A Serving Layer soma os dois para dar o total atual

Uso:
  python serving_layer.py
  (exibe o dashboard combinando batch + speed)
"""

import time
import os
from pathlib import Path
from datetime import datetime
import pandas as pd


# ── Configurações ─────────────────────────────────────────────
BATCH_RESULTS_DIR = Path("./batch_results")


def carregar_dados_batch() -> dict:
    """
    Carrega os resultados mais recentes do batch.
    Em produção, isso seria uma consulta ao Data Warehouse ou banco de dados.
    """
    resultado = {"disponivel": False}

    # Verifica se existe resultado batch
    arquivo_batch = BATCH_RESULTS_DIR / "latest_por_produto.parquet"

    if not arquivo_batch.exists():
        return resultado

    try:
        df_batch = pd.read_parquet(arquivo_batch)
        arquivo_completo = BATCH_RESULTS_DIR / "latest_completo.parquet"
        df_completo = pd.read_parquet(arquivo_completo)

        resultado = {
            "disponivel":   True,
            "por_produto":  df_batch,
            "total_vendas": len(df_completo),
            "receita_total": float(df_completo["receita"].sum()) if "receita" in df_completo.columns
                             else float((df_completo["preco"] * df_completo["quantidade"]).sum()),
            "timestamp":    datetime.fromtimestamp(arquivo_batch.stat().st_mtime).isoformat(),
        }
    except Exception as e:
        print(f"  ⚠️  Erro ao carregar batch: {e}")

    return resultado


def exibir_serving_layer():
    """
    Exibe o painel combinado da Serving Layer.
    Em produção, isso seria uma API REST que retorna JSON.
    """
    print("\n" + "═" * 65)
    print("  🎯 SERVING LAYER — Visão Unificada")
    print("═" * 65)

    # Carrega dados batch
    batch = carregar_dados_batch()

    if batch["disponivel"]:
        print(f"\n  📦 DADOS BATCH (histórico completo):")
        print(f"     Timestamp do último job: {batch['timestamp']}")
        print(f"     Total de vendas (batch): {batch['total_vendas']}")
        print(f"     Receita total (batch):   R$ {batch['receita_total']:.2f}")
        print()
        print("     Por produto (batch):")
        print(batch["por_produto"].to_string(max_rows=10))
    else:
        print("  📦 DADOS BATCH: não disponível")
        print("     Execute: python batch_layer.py")

    print()
    print("  ⚡ DADOS SPEED (tempo real):")
    print("     Execute speed_layer.py em outro terminal")
    print("     para ver os dados em tempo real aqui.")

    print()
    print("  🔀 COMBINAÇÃO (Batch + Speed):")
    print("     Em produção, a Serving Layer mergeria os dois resultados:")
    print("     resultado_final = resultado_batch + incremento_speed")
    print()
    print("     Exemplo:")
    print("       Batch  → 1.000 vendas, R$ 50.000 (até as 23:00)")
    print("       Speed  → 15 vendas, R$ 750 (últimos 5 min)")
    print("       Total  → 1.015 vendas, R$ 50.750 (agora)")
    print("═" * 65)


if __name__ == "__main__":
    print("=" * 65)
    print("  🎯 SERVING LAYER INICIADA")
    print("  Combinando resultados de Batch + Speed Layer")
    print("  (atualizando a cada 10 segundos)")
    print("=" * 65)

    try:
        while True:
            exibir_serving_layer()
            time.sleep(10)
    except KeyboardInterrupt:
        print("\n⛔ Serving Layer encerrada")

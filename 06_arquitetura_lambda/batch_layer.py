"""
batch_layer.py — Camada Batch (Arquitetura Lambda)
───────────────────────────────────────────────────
A Batch Layer processa TODOS os dados históricos de forma completa.
Ela roda periodicamente (ex: a cada hora) e produz resultados
precisos e completos — ao contrário da Speed Layer que só tem dados recentes.

O que este script faz:
  - Lê TODOS os dados do topic Kafka desde o início (from beginning)
  - Calcula métricas agregadas completas
  - Salva os resultados em um arquivo Parquet (simulando o Data Warehouse)
  - Pode ser agendado para rodar periodicamente (cron job)

Papel na Arquitetura Lambda:
  Kafka → [Batch Layer] → Resultados completos (horas de latência)
                        → Dados históricos disponíveis para o Serving Layer

Uso:
  python batch_layer.py
  (roda e termina — resultados salvos em batch_results/)
"""

import json
import time
import os
from datetime import datetime
from pathlib import Path
from kafka import KafkaConsumer
import pandas as pd


# ── Configurações ─────────────────────────────────────────────
KAFKA_BROKER   = "localhost:9092"
KAFKA_TOPIC    = "vendas"
CONSUMER_GROUP = "grupo-batch-layer"   # grupo exclusivo da batch

# Pasta onde os resultados batch são salvos
BATCH_RESULTS_DIR = Path("./batch_results")
BATCH_RESULTS_DIR.mkdir(exist_ok=True)


def consumir_todos_os_dados() -> list[dict]:
    """
    Lê TODOS os dados disponíveis no topic Kafka desde o início.
    A Batch Layer sempre reprocessa tudo para garantir resultados completos.

    Por que reprocessar tudo?
      - Garante que nenhum dado foi perdido
      - Corrige eventuais erros da Speed Layer
      - Produz métricas completas e precisas
    """
    print("  📥 Lendo todos os dados do Kafka (from beginning)...")

    # Usa um group_id único com timestamp para não usar offset salvo
    # Isso garante que lemos do início do topic sempre
    group_id_unico = f"batch-job-{int(time.time())}"

    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        group_id=group_id_unico,
        auto_offset_reset="earliest",   # SEMPRE começa do início
        enable_auto_commit=False,        # não precisamos commitar (read-only)
        value_deserializer=lambda d: json.loads(d.decode("utf-8")),
        consumer_timeout_ms=3000,        # para de esperar após 3s sem mensagens
    )

    dados = []
    for mensagem in consumer:
        dado = mensagem.value
        dado["_offset"]    = mensagem.offset
        dado["_partition"] = mensagem.partition
        dados.append(dado)

    consumer.close()
    return dados


def calcular_metricas_batch(dados: list[dict]) -> dict:
    """
    Calcula métricas completas sobre todos os dados históricos.
    Aqui ficaria toda a lógica de negócio da Batch Layer.
    """
    if not dados:
        return {}

    df = pd.DataFrame(dados)

    # Garante que colunas numéricas estão com tipo correto
    df["preco"]     = pd.to_numeric(df["preco"],     errors="coerce").fillna(0)
    df["quantidade"] = pd.to_numeric(df["quantidade"], errors="coerce").fillna(0)
    df["receita"]   = df["preco"] * df["quantidade"]

    # ── Métricas Globais ──────────────────────────────────────
    metricas_globais = {
        "total_vendas":     len(df),
        "receita_total":    float(df["receita"].sum()),
        "ticket_medio":     float(df["preco"].mean()),
        "produto_mais_vendido": df["produto"].value_counts().index[0] if len(df) > 0 else None,
    }

    # ── Métricas por Produto ──────────────────────────────────
    por_produto = (
        df.groupby("produto")
        .agg(
            total_vendas=("venda_id", "count"),
            receita_total=("receita", "sum"),
            preco_medio=("preco", "mean"),
            quantidade_total=("quantidade", "sum"),
        )
        .round(2)
        .sort_values("receita_total", ascending=False)
    )

    return {
        "metricas_globais": metricas_globais,
        "por_produto":      por_produto,
        "dataframe_completo": df,
    }


def salvar_resultados(metricas: dict, timestamp: str):
    """
    Salva os resultados do batch em Parquet para o Serving Layer consumir.
    """
    if not metricas:
        return

    # Salva métricas por produto
    caminho_produto = BATCH_RESULTS_DIR / f"por_produto_{timestamp}.parquet"
    metricas["por_produto"].to_parquet(caminho_produto)

    # Salva dataset completo
    caminho_completo = BATCH_RESULTS_DIR / f"dataset_completo_{timestamp}.parquet"
    metricas["dataframe_completo"].to_parquet(caminho_completo, index=False)

    # Salva também o arquivo "latest" — o mais recente, para o Serving Layer
    metricas["por_produto"].to_parquet(BATCH_RESULTS_DIR / "latest_por_produto.parquet")
    metricas["dataframe_completo"].to_parquet(BATCH_RESULTS_DIR / "latest_completo.parquet", index=False)

    print(f"  💾 Resultados salvos em: {BATCH_RESULTS_DIR}/")


def executar_batch():
    """Executa o job batch completo."""

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

    print("=" * 60)
    print(f"  📦 BATCH LAYER — Job iniciado: {timestamp}")
    print(f"  Topic: {KAFKA_TOPIC}")
    print("=" * 60)

    inicio = time.time()

    # 1. Consome todos os dados
    dados = consumir_todos_os_dados()

    if not dados:
        print("  ⚠️  Nenhum dado encontrado no topic. Publique mensagens primeiro.")
        return

    print(f"  ✅ {len(dados)} registros lidos do Kafka")

    # 2. Calcula métricas
    print("  🔢 Calculando métricas...")
    metricas = calcular_metricas_batch(dados)

    # 3. Exibe resultado
    globais = metricas["metricas_globais"]
    print("\n  📊 RESULTADOS BATCH (histórico completo):")
    print(f"     Total de vendas:     {globais['total_vendas']:>8}")
    print(f"     Receita total:       R$ {globais['receita_total']:>10.2f}")
    print(f"     Ticket médio:        R$ {globais['ticket_medio']:>10.2f}")
    print(f"     Produto mais vendido: {globais['produto_mais_vendido']}")
    print()
    print("  Por produto:")
    print(metricas["por_produto"].to_string())

    # 4. Salva resultados
    salvar_resultados(metricas, timestamp)

    duracao = time.time() - inicio
    print(f"\n  ✅ Job batch concluído em {duracao:.2f}s")
    print(f"  ⏰ Próxima execução: agendar com cron ou scheduler")
    print("=" * 60)


if __name__ == "__main__":
    executar_batch()

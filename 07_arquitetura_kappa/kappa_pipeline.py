"""
kappa_pipeline.py — Pipeline Kappa (Arquitetura Kappa)
────────────────────────────────────────────────────────
Na Arquitetura Kappa, TODO o processamento é feito via streaming.
Não existe uma batch layer separada.

Este pipeline:
  1. Consome eventos do Kafka em tempo real
  2. Processa e agrega com janelas deslizantes
  3. Persiste no Delta Lake (que serve tanto real-time quanto histórico)
  4. Mantém estado para agregações contínuas

Diferença chave para o Lambda:
  - Aqui o Delta Lake armazena TUDO (histórico + real-time)
  - Não precisamos de um job batch separado
  - Para "reprocessar", criamos um novo consumer group e relemos o Kafka

Uso:
  python kappa_pipeline.py
"""

import json
import os
import time
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from kafka import KafkaConsumer
import pandas as pd
from deltalake import write_deltalake


# ── Configurações ─────────────────────────────────────────────
KAFKA_BROKER   = "localhost:9092"
KAFKA_TOPIC    = "vendas"
CONSUMER_GROUP = "grupo-kappa-pipeline"

DELTA_PATH = "./delta_lake/kappa_vendas"
BATCH_SIZE = 10   # escreve no Delta a cada 10 eventos


# ── Estado do Pipeline ─────────────────────────────────────────
# Na Kappa, o estado é mantido em memória (ou em um store como RocksDB)
# e atualizado de forma incremental a cada evento
estado = {
    "total_vendas":  0,
    "receita_total": 0.0,
    "por_produto":   defaultdict(lambda: {"vendas": 0, "receita": 0.0}),
    "versao":        0,
}


def processar_evento(dado: dict, offset: int, partition: int) -> dict:
    """
    Processa um evento e atualiza o estado em memória.
    Retorna o registro enriquecido para persistência.

    Na Kappa, cada evento é processado UMA VEZ em ordem.
    O estado acumula incrementalmente.
    """
    produto    = dado.get("produto", "Desconhecido")
    preco      = float(dado.get("preco", 0))
    quantidade = int(dado.get("quantidade", 1))
    receita    = preco * quantidade

    # Atualiza estado global
    estado["total_vendas"]  += 1
    estado["receita_total"] += receita

    # Atualiza estado por produto
    estado["por_produto"][produto]["vendas"]  += 1
    estado["por_produto"][produto]["receita"] += receita

    # Retorna registro enriquecido
    return {
        "venda_id":        dado.get("venda_id"),
        "produto":         produto,
        "quantidade":      quantidade,
        "preco":           preco,
        "receita":         receita,
        "timestamp":       dado.get("timestamp", ""),
        "kafka_offset":    offset,
        "kafka_partition": partition,
        "processado_em":   datetime.now().isoformat(),
        # Métricas acumuladas até este ponto (estado atual)
        "estado_total_vendas":    estado["total_vendas"],
        "estado_receita_acumulada": round(estado["receita_total"], 2),
    }


def persistir_batch(batch: list[dict], consumer):
    """
    Persiste o batch no Delta Lake e commita o offset.
    """
    if not batch:
        return

    Path(DELTA_PATH).mkdir(parents=True, exist_ok=True)

    df = pd.DataFrame(batch)
    df["venda_id"]        = df["venda_id"].astype("Int64")
    df["quantidade"]      = df["quantidade"].astype("Int64")
    df["kafka_offset"]    = df["kafka_offset"].astype("Int64")
    df["kafka_partition"] = df["kafka_partition"].astype("Int32")

    try:
        write_deltalake(DELTA_PATH, df, mode="append")
        consumer.commit()
        estado["versao"] += 1
        print(f"\n  💾 Batch persistido no Delta Lake | Versão: {estado['versao']}")
    except Exception as e:
        print(f"  ❌ Erro ao persistir: {e}")


def exibir_estado():
    """Exibe o estado atual do pipeline."""
    print(
        f"  Estado atual → "
        f"Vendas: {estado['total_vendas']:4d} | "
        f"Receita: R$ {estado['receita_total']:10.2f} | "
        f"Versões Delta: {estado['versao']}"
    )


def executar_pipeline():
    print("=" * 65)
    print("  ∞ KAPPA PIPELINE — Streaming como única camada")
    print("=" * 65)
    print(f"  Kafka:       {KAFKA_BROKER} | Topic: {KAFKA_TOPIC}")
    print(f"  Delta Lake:  {DELTA_PATH}")
    print(f"  Grupo:       {CONSUMER_GROUP}")
    print(f"  (pressione Ctrl+C para parar)")
    print("=" * 65)

    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        group_id=CONSUMER_GROUP,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda d: json.loads(d.decode("utf-8")),
    )

    batch: list[dict] = []

    try:
        for mensagem in consumer:
            dado = mensagem.value
            registro = processar_evento(dado, mensagem.offset, mensagem.partition)
            batch.append(registro)

            print(
                f"  ← Offset {mensagem.offset:5d} | "
                f"{dado.get('produto'):12s} | "
                f"R$ {dado.get('preco'):8.2f} | "
                f"Buffer: {len(batch)}/{BATCH_SIZE}"
            )

            if len(batch) >= BATCH_SIZE:
                persistir_batch(batch, consumer)
                exibir_estado()
                batch = []

    except KeyboardInterrupt:
        print("\n⛔ Pipeline Kappa encerrado")
        if batch:
            persistir_batch(batch, consumer)

    finally:
        consumer.close()
        print(f"\n📊 Estado final:")
        print(f"   Total vendas:  {estado['total_vendas']}")
        print(f"   Receita total: R$ {estado['receita_total']:.2f}")
        print(f"   Versões Delta: {estado['versao']}")
        print(f"\n💡 Para reprocessar com nova lógica:")
        print(f"   python 07_arquitetura_kappa/reprocessamento.py")


if __name__ == "__main__":
    executar_pipeline()

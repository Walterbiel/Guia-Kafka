"""
consumer_pedidos_lake.py — Projeto 01: E-commerce
───────────────────────────────────────────────────
Consumer que grava pedidos do Kafka no Delta Lake em tempo real.
Roda em PARALELO com o consumer_pedidos_db.py — ambos leem o mesmo topic
mas com consumer groups diferentes (independentes).

Uso:
  python consumer_pedidos_lake.py
"""

import json
import time
from datetime import datetime
from pathlib import Path
from kafka import KafkaConsumer
import pandas as pd
from deltalake import write_deltalake

KAFKA_BROKER   = "localhost:9092"
TOPIC          = "ecommerce-pedidos"
CONSUMER_GROUP = "grupo-ecommerce-lake"
DELTA_PATH     = "./delta_lake/ecommerce_pedidos"
BATCH_SIZE     = 8

def executar():
    Path(DELTA_PATH).mkdir(parents=True, exist_ok=True)

    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        group_id=CONSUMER_GROUP,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda d: json.loads(d.decode("utf-8")),
    )

    print(f"🛒 Consumer Delta Lake iniciado | Topic: {TOPIC}")
    print(f"   Delta Lake: {DELTA_PATH}\n")

    batch = []
    total = 0
    escritas = 0

    def flush():
        nonlocal total, escritas
        if not batch:
            return
        df = pd.DataFrame(batch)
        df["ingestado_em"] = datetime.now().isoformat()
        df["quantidade"] = df["quantidade"].astype("Int64")
        # Garante que colunas numéricas estão corretas
        for col in ["preco_unitario", "valor_total"]:
            df[col] = pd.to_numeric(df[col], errors="coerce")

        write_deltalake(DELTA_PATH, df, mode="append")
        consumer.commit()
        total += len(batch)
        escritas += 1
        print(f"  💾 Delta Lake: {len(batch)} pedidos escritos | Versão {escritas} | Total: {total}")
        batch.clear()

    try:
        for mensagem in consumer:
            dado = mensagem.value
            dado["kafka_offset"]    = mensagem.offset
            dado["kafka_partition"] = mensagem.partition
            batch.append(dado)
            print(f"  ← Lake: {dado['pedido_id']} | {dado['produto_nome']} | R$ {dado['valor_total']}")
            if len(batch) >= BATCH_SIZE:
                flush()

    except KeyboardInterrupt:
        print(f"\n⛔ Consumer Lake encerrado")
        flush()
    finally:
        consumer.close()
        print(f"📊 Total: {escritas} escritas | {total} pedidos no Delta Lake")
        print(f"\n💡 Ler os dados:")
        print(f"   from deltalake import DeltaTable")
        print(f"   df = DeltaTable('{DELTA_PATH}').to_pandas()")

if __name__ == "__main__":
    executar()

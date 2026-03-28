"""
consumer_sensores_delta.py — Projeto 03: IoT
─────────────────────────────────────────────
Consumer que processa leituras de sensores em tempo real:
  - Detecta anomalias e dispara alertas imediatos
  - Persiste TODAS as leituras no Delta Lake para análise histórica
  - Mantém estatísticas por sensor em memória

Uso:
  Terminal 1: python consumer_sensores_delta.py
  Terminal 2: python producer_sensores.py
"""

import json
import time
from collections import defaultdict, deque
from datetime import datetime
from pathlib import Path
from kafka import KafkaConsumer
import pandas as pd
from deltalake import write_deltalake


KAFKA_BROKER   = "localhost:9092"
TOPIC          = "iot-sensores"
CONSUMER_GROUP = "grupo-iot-delta"
DELTA_PATH     = "./delta_lake/iot_sensores"
BATCH_SIZE     = 20

# Histórico recente por sensor (para calcular médias)
historico: dict = defaultdict(lambda: deque(maxlen=30))  # últimas 30 leituras
alertas_por_sensor: dict = defaultdict(int)


def analisar_leitura(dado: dict) -> str:
    """
    Analisa a leitura e retorna ação recomendada.
    """
    sensor_id   = dado["sensor_id"]
    temperatura = dado["temperatura"]
    status      = dado["status"]

    # Adiciona ao histórico do sensor
    historico[sensor_id].append(temperatura)

    # Calcula média das últimas leituras
    media = sum(historico[sensor_id]) / len(historico[sensor_id])

    if status == "CRITICO":
        alertas_por_sensor[sensor_id] += 1
        return f"ALERTA CRÍTICO (média: {media:.1f}°C)"
    elif status == "ALERTA":
        return f"MONITORAR (média: {media:.1f}°C)"
    else:
        return f"OK (média: {media:.1f}°C)"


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

    print("=" * 70)
    print("  🌡️  IOT CONSUMER — Análise em Real-Time + Delta Lake")
    print("=" * 70)
    print(f"  Topic:      {TOPIC}")
    print(f"  Delta Lake: {DELTA_PATH}")
    print(f"  Batch:      {BATCH_SIZE} leituras por escrita")
    print(f"  (Ctrl+C para parar)")
    print("=" * 70)

    batch = []
    total = 0
    escritas = 0

    def flush():
        nonlocal total, escritas
        if not batch:
            return
        df = pd.DataFrame(batch)
        df["temperatura"] = pd.to_numeric(df["temperatura"], errors="coerce")
        df["umidade"]     = pd.to_numeric(df["umidade"],     errors="coerce")
        df["ingestado_em"] = datetime.now().isoformat()
        write_deltalake(DELTA_PATH, df, mode="append")
        consumer.commit()
        total  += len(batch)
        escritas += 1
        print(f"\n  💾 Delta Lake: {len(batch)} leituras gravadas | Versão {escritas} | Total: {total}\n")
        batch.clear()

    try:
        for mensagem in consumer:
            dado = mensagem.value
            acao = analisar_leitura(dado)

            sensor = dado["sensor_id"]
            temp   = dado["temperatura"]
            status = dado["status"]
            local  = dado["local"]

            icone = {"NORMAL": "🟢", "ALERTA": "🟡", "CRITICO": "🔴"}.get(status, "⚪")

            if status in ("ALERTA", "CRITICO"):
                print(f"  {icone} {sensor} ({local:20s}) | {temp:6.1f}°C | {acao}")
                if status == "CRITICO":
                    print(f"  🚨 AÇÃO NECESSÁRIA: Verificar sensor {sensor} no local '{local}'!")

            # Enriquece o dado com metadados
            dado["kafka_offset"]    = mensagem.offset
            dado["kafka_partition"] = mensagem.partition
            batch.append(dado)

            if len(batch) >= BATCH_SIZE:
                flush()

    except KeyboardInterrupt:
        print("\n⛔ Consumer IoT encerrado")
        flush()

        # Resumo de alertas
        print("\n📊 Resumo de alertas por sensor:")
        for sensor, count in sorted(alertas_por_sensor.items()):
            print(f"   {sensor}: {count} alertas críticos")

        print(f"\n💡 Analisar dados históricos:")
        print(f"   from deltalake import DeltaTable")
        print(f"   dt = DeltaTable('{DELTA_PATH}')")
        print(f"   df = dt.to_pandas()")
        print(f"   df[df['status']=='CRITICO'].groupby('sensor_id')['temperatura'].describe()")

    finally:
        consumer.close()

if __name__ == "__main__":
    executar()

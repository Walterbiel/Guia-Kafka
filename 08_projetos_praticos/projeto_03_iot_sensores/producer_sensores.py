"""
producer_sensores.py — Projeto 03: IoT - Sensores em Real-Time
───────────────────────────────────────────────────────────────
Simula sensores IoT enviando leituras de temperatura e umidade.

Cenário real:
  Fábricas, data centers, estufas agrícolas e hospitais têm sensores
  que monitoram condições ambientais a cada segundo.
  Valores fora do normal precisam de alerta imediato.

Sensores simulados:
  - Sensor A: Sala de Servidores (temperatura deve estar entre 18°C e 24°C)
  - Sensor B: Linha de Produção   (temperatura deve estar entre 20°C e 35°C)
  - Sensor C: Câmara Frigorífica  (temperatura deve estar entre -5°C e 5°C)
  - Sensor D: Sala Limpa          (temperatura 21-23°C, umidade 40-60%)

Uso:
  python producer_sensores.py
"""

import json
import time
import random
import math
from kafka import KafkaProducer

KAFKA_BROKER = "localhost:9092"
TOPIC = "iot-sensores"

# Configuração dos sensores com faixas normais e de alarme
SENSORES = {
    "SENSOR-A": {
        "local": "Sala de Servidores",
        "temp_normal": (18, 24),    # faixa normal
        "temp_alerta": (16, 28),    # faixa de alerta (antes do crítico)
        "umid_normal": (40, 60),
        "base_temp": 21.0,
        "base_umid": 50.0,
    },
    "SENSOR-B": {
        "local": "Linha de Produção",
        "temp_normal": (20, 35),
        "temp_alerta": (18, 40),
        "umid_normal": (30, 70),
        "base_temp": 28.0,
        "base_umid": 55.0,
    },
    "SENSOR-C": {
        "local": "Câmara Frigorífica",
        "temp_normal": (-5, 5),
        "temp_alerta": (-8, 8),
        "umid_normal": (80, 95),
        "base_temp": 2.0,
        "base_umid": 88.0,
    },
    "SENSOR-D": {
        "local": "Sala Limpa",
        "temp_normal": (21, 23),
        "temp_alerta": (19, 25),
        "umid_normal": (40, 60),
        "base_temp": 22.0,
        "base_umid": 50.0,
    },
}

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

print("🌡️  IOT PRODUCER INICIADO")
print(f"   Topic: {TOPIC}")
print(f"   {len(SENSORES)} sensores ativos | leitura a cada 1 segundo")
print(f"   (Ctrl+C para parar)\n")

tick = 0   # contador para simular tendências ao longo do tempo

try:
    while True:
        tick += 1

        for sensor_id, config in SENSORES.items():
            # Simula variação realista com ruído + tendência senoidal
            # O seno cria uma variação suave ao longo do tempo
            variacao_temp = math.sin(tick * 0.1) * 2 + random.gauss(0, 0.5)
            variacao_umid = math.cos(tick * 0.08) * 3 + random.gauss(0, 1)

            temperatura = round(config["base_temp"] + variacao_temp, 2)
            umidade     = round(config["base_umid"] + variacao_umid, 2)

            # Simula anomalias ocasionais (5% das leituras)
            if random.random() < 0.05:
                # Temperatura fora do normal
                temperatura += random.choice([-1, 1]) * random.uniform(5, 15)
                temperatura = round(temperatura, 2)

            # Determina o status baseado nas faixas configuradas
            t_min_normal, t_max_normal = config["temp_normal"]
            t_min_alerta, t_max_alerta = config["temp_alerta"]

            if t_min_normal <= temperatura <= t_max_normal:
                status = "NORMAL"
            elif t_min_alerta <= temperatura <= t_max_alerta:
                status = "ALERTA"
            else:
                status = "CRITICO"

            leitura = {
                "sensor_id":   sensor_id,
                "local":       config["local"],
                "temperatura": temperatura,
                "umidade":     round(max(0, min(100, umidade)), 2),  # 0-100%
                "status":      status,
                "unidade_temp": "Celsius",
                "tick":        tick,
                "timestamp":   time.strftime("%Y-%m-%dT%H:%M:%S"),
            }

            future = producer.send(topic=TOPIC, key=sensor_id, value=leitura)
            future.get(timeout=5)

            # Exibe com indicador visual de status
            icone = {"NORMAL": "🟢", "ALERTA": "🟡", "CRITICO": "🔴"}.get(status, "⚪")
            print(
                f"  {icone} {sensor_id} ({config['local']:20s}) | "
                f"Temp: {temperatura:6.1f}°C | "
                f"Umid: {umidade:5.1f}% | "
                f"{status}"
            )

        print()  # linha em branco entre ticks
        time.sleep(1)   # 1 leitura por segundo por sensor

except KeyboardInterrupt:
    print(f"\n⛔ Producer IoT encerrado | {tick} leituras geradas por sensor")
finally:
    producer.flush()
    producer.close()

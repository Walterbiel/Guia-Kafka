"""
producer_simples.py
────────────────────
Producer básico usando a biblioteca kafka-python.

O que este arquivo demonstra:
  - Como criar um KafkaProducer
  - Como serializar mensagens JSON
  - Como enviar mensagens para um topic
  - Como verificar a confirmação de entrega

Pré-requisito:
  - Kafka rodando: cd 02_setup && docker compose up -d

Uso:
  python producer_simples.py
"""

import json
import time
import random
from kafka import KafkaProducer


# ── Configurações ─────────────────────────────────────────────
KAFKA_BROKER = "localhost:9092"   # endereço do broker
TOPIC        = "vendas"           # topic onde vamos publicar
TOTAL_MSGS   = 10                 # quantas mensagens vamos enviar


# ── Criação do Producer ───────────────────────────────────────
# KafkaProducer é a classe principal da biblioteca kafka-python
# Parâmetros importantes:
#   bootstrap_servers: endereço(s) do(s) broker(s)
#   value_serializer:  função que converte Python → bytes
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda mensagem: json.dumps(mensagem).encode("utf-8"),
    # acks='all' → aguarda confirmação de TODAS as réplicas (mais seguro)
    # acks=1     → aguarda apenas o líder (mais rápido, padrão)
    # acks=0     → não aguarda confirmação (mais rápido, menos seguro)
    acks="all",
)

print(f"✅ Producer conectado ao Kafka em {KAFKA_BROKER}")
print(f"📤 Enviando {TOTAL_MSGS} mensagens para o topic '{TOPIC}'...")
print("-" * 50)


# ── Envio das Mensagens ────────────────────────────────────────
produtos = ["Notebook", "Mouse", "Teclado", "Monitor", "Headset", "Webcam"]

for i in range(1, TOTAL_MSGS + 1):

    # Monta a mensagem como dicionário Python
    # (será convertida para JSON pelo value_serializer)
    mensagem = {
        "venda_id":  i,
        "produto":   random.choice(produtos),
        "quantidade": random.randint(1, 5),
        "preco":     round(random.uniform(50.0, 3000.0), 2),
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S"),
    }

    # producer.send() envia a mensagem de forma ASSÍNCRONA
    # Retorna um "future" — a mensagem pode estar no buffer ainda
    # Parâmetros:
    #   topic: nome do topic de destino
    #   value: o dado a ser enviado (já serializado pelo serializer)
    #   key:   chave opcional para particionamento (aqui não usamos)
    future = producer.send(topic=TOPIC, value=mensagem)

    # future.get(timeout=10) aguarda a confirmação de entrega
    # Retorna metadata com informações sobre onde a mensagem foi gravada
    metadata = future.get(timeout=10)

    print(
        f"[MSG {i:02d}] ✅ Enviado → "
        f"Partição: {metadata.partition} | "
        f"Offset: {metadata.offset} | "
        f"Produto: {mensagem['produto']} | "
        f"Preço: R$ {mensagem['preco']}"
    )

    time.sleep(0.5)  # pausa meio segundo entre mensagens (para visualizar)


# ── Finalização ────────────────────────────────────────────────
# flush() garante que todas as mensagens ainda no buffer foram enviadas
# Importante chamar antes de fechar o producer
producer.flush()

# close() fecha a conexão corretamente e libera recursos
producer.close()

print("-" * 50)
print(f"✅ {TOTAL_MSGS} mensagens enviadas com sucesso!")
print(f"📊 Visualize no Kafka UI: http://localhost:8080")
print(f"   Topic: {TOPIC}")

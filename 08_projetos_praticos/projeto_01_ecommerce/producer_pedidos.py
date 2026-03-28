"""
producer_pedidos.py — Projeto 01: E-commerce em Real-Time
──────────────────────────────────────────────────────────
Simula um sistema de e-commerce gerando pedidos continuamente.

Cada pedido publicado no Kafka será consumido por DOIS consumers:
  1. consumer_pedidos_db.py   → grava no PostgreSQL
  2. consumer_pedidos_lake.py → grava no Delta Lake

Isso demonstra o poder do Kafka: um dado publicado uma vez
pode ser consumido por múltiplos sistemas independentemente.

Uso:
  python producer_pedidos.py
"""

import json
import time
import random
from kafka import KafkaProducer
from faker import Faker

fake = Faker("pt_BR")   # dados fictícios em português

KAFKA_BROKER = "localhost:9092"
TOPIC = "ecommerce-pedidos"

# Catálogo de produtos fictícios
PRODUTOS = [
    {"nome": "Notebook Gamer",     "preco_base": 4500.00, "categoria": "Informatica"},
    {"nome": "Mouse Sem Fio",      "preco_base": 120.00,  "categoria": "Informatica"},
    {"nome": "Teclado Mecânico",   "preco_base": 350.00,  "categoria": "Informatica"},
    {"nome": "Monitor 27\"",       "preco_base": 1800.00, "categoria": "Informatica"},
    {"nome": "Headset Bluetooth",  "preco_base": 280.00,  "categoria": "Audio"},
    {"nome": "Webcam HD",          "preco_base": 190.00,  "categoria": "Informatica"},
    {"nome": "SSD 1TB",            "preco_base": 350.00,  "categoria": "Armazenamento"},
    {"nome": "Cadeira Gamer",      "preco_base": 1200.00, "categoria": "Moveis"},
    {"nome": "Caixa de Som",       "preco_base": 230.00,  "categoria": "Audio"},
    {"nome": "Tablet",             "preco_base": 1600.00, "categoria": "Dispositivos"},
]

STATUS_INICIAL = ["criado", "aguardando_pagamento"]
FORMAS_PAGAMENTO = ["cartao_credito", "pix", "boleto", "cartao_debito"]

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    acks="all",
)

print(f"🛒 E-COMMERCE PRODUCER INICIADO")
print(f"   Topic: {TOPIC}")
print(f"   Gerando pedidos continuamente... (Ctrl+C para parar)\n")

pedido_id = 1

try:
    while True:
        produto = random.choice(PRODUTOS)
        quantidade = random.randint(1, 3)

        # Varia o preço ±10% para simular promoções
        variacao = random.uniform(0.90, 1.10)
        preco_unitario = round(produto["preco_base"] * variacao, 2)
        valor_total = round(preco_unitario * quantidade, 2)

        pedido = {
            "pedido_id":        f"PED-{pedido_id:06d}",
            "cliente_id":       fake.cpf().replace(".", "").replace("-", ""),
            "cliente_nome":     fake.name(),
            "cliente_email":    fake.email(),
            "produto_nome":     produto["nome"],
            "produto_categoria": produto["categoria"],
            "quantidade":       quantidade,
            "preco_unitario":   preco_unitario,
            "valor_total":      valor_total,
            "forma_pagamento":  random.choice(FORMAS_PAGAMENTO),
            "status":           random.choice(STATUS_INICIAL),
            "endereco_cep":     fake.postcode(),
            "timestamp":        time.strftime("%Y-%m-%dT%H:%M:%S"),
        }

        # Usa cliente_id como chave → pedidos do mesmo cliente ficam ordenados
        future = producer.send(
            topic=TOPIC,
            key=pedido["cliente_id"],
            value=pedido,
        )
        metadata = future.get(timeout=10)

        print(
            f"[PEDIDO {pedido_id:04d}] "
            f"{pedido['produto_nome']:20s} | "
            f"R$ {pedido['valor_total']:8.2f} | "
            f"{pedido['status']:25s} | "
            f"Offset: {metadata.offset}"
        )

        pedido_id += 1
        time.sleep(random.uniform(0.3, 1.5))  # intervalo aleatório

except KeyboardInterrupt:
    print(f"\n⛔ Producer encerrado | {pedido_id - 1} pedidos gerados")
finally:
    producer.flush()
    producer.close()

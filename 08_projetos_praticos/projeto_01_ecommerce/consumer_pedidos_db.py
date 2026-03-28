"""
consumer_pedidos_db.py — Projeto 01: E-commerce
─────────────────────────────────────────────────
Consumer que grava pedidos do Kafka no PostgreSQL em tempo real.

Uso:
  python consumer_pedidos_db.py
"""

import json
import os
from dotenv import load_dotenv
from kafka import KafkaConsumer
import psycopg2
from psycopg2.extras import execute_batch

load_dotenv()

KAFKA_BROKER   = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC          = "ecommerce-pedidos"
CONSUMER_GROUP = "grupo-ecommerce-db"
BATCH_SIZE     = 5

# ── Cria a tabela se não existir ──────────────────────────────
SQL_CREATE = """
CREATE TABLE IF NOT EXISTS pedidos_ecommerce (
    id                  SERIAL PRIMARY KEY,
    pedido_id           VARCHAR(20) UNIQUE,
    cliente_id          VARCHAR(20),
    cliente_nome        VARCHAR(100),
    cliente_email       VARCHAR(100),
    produto_nome        VARCHAR(100),
    produto_categoria   VARCHAR(50),
    quantidade          INTEGER,
    preco_unitario      NUMERIC(10,2),
    valor_total         NUMERIC(10,2),
    forma_pagamento     VARCHAR(30),
    status              VARCHAR(30),
    endereco_cep        VARCHAR(10),
    event_timestamp     VARCHAR(30),
    kafka_offset        BIGINT,
    processado_em       TIMESTAMP DEFAULT NOW()
);
"""

SQL_INSERT = """
    INSERT INTO pedidos_ecommerce
        (pedido_id, cliente_id, cliente_nome, cliente_email,
         produto_nome, produto_categoria, quantidade, preco_unitario,
         valor_total, forma_pagamento, status, endereco_cep,
         event_timestamp, kafka_offset)
    VALUES
        (%(pedido_id)s, %(cliente_id)s, %(cliente_nome)s, %(cliente_email)s,
         %(produto_nome)s, %(produto_categoria)s, %(quantidade)s, %(preco_unitario)s,
         %(valor_total)s, %(forma_pagamento)s, %(status)s, %(endereco_cep)s,
         %(timestamp)s, %(kafka_offset)s)
    ON CONFLICT (pedido_id) DO NOTHING
"""

def executar():
    # Conexão PostgreSQL
    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        dbname=os.getenv("POSTGRES_DB", "kafka_demo"),
        user=os.getenv("POSTGRES_USER", "postgres"),
        password=os.getenv("POSTGRES_PASSWORD", "postgres123"),
    )
    cursor = conn.cursor()
    cursor.execute(SQL_CREATE)
    conn.commit()
    print("✅ Tabela pedidos_ecommerce verificada/criada")

    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        group_id=CONSUMER_GROUP,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda d: json.loads(d.decode("utf-8")),
    )

    print(f"🛒 Consumer DB iniciado | Topic: {TOPIC}")
    print("   Gravando pedidos no PostgreSQL...\n")

    batch = []
    total = 0

    try:
        for mensagem in consumer:
            dado = mensagem.value
            dado["kafka_offset"] = mensagem.offset
            batch.append(dado)

            print(f"  ← DB: {dado['pedido_id']} | {dado['produto_nome']} | R$ {dado['valor_total']}")

            if len(batch) >= BATCH_SIZE:
                cursor_batch = conn.cursor()
                execute_batch(cursor_batch, SQL_INSERT, batch)
                conn.commit()
                consumer.commit()
                total += len(batch)
                print(f"  💾 {len(batch)} pedidos gravados no PostgreSQL | Total: {total}")
                batch = []

    except KeyboardInterrupt:
        print(f"\n⛔ Consumer DB encerrado | Total: {total} pedidos gravados")
        if batch:
            cursor_batch = conn.cursor()
            execute_batch(cursor_batch, SQL_INSERT, batch)
            conn.commit()
    finally:
        consumer.close()
        conn.close()

if __name__ == "__main__":
    executar()

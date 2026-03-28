"""
pipeline_postgresql.py
───────────────────────
Pipeline completo: Kafka → PostgreSQL em tempo real.

Arquitetura:
  Producer (vendas) → Topic Kafka → Consumer → PostgreSQL

O que este pipeline faz:
  1. Consome mensagens do topic 'vendas' no Kafka
  2. Converte cada mensagem em uma linha de banco de dados
  3. Insere no PostgreSQL em tempo real
  4. Commita o offset no Kafka após gravar com sucesso

Estratégia de inserção:
  - Insere em batch (a cada N mensagens) para melhor performance
  - Usa transação para garantir consistência (tudo ou nada)
  - Em caso de falha na inserção, o offset NÃO é commitado
    → a mensagem será reprocessada (at-least-once delivery)

Pré-requisitos:
  - Kafka rodando: cd 02_setup && docker compose up -d
  - PostgreSQL rodando: incluído no docker-compose.yml acima
  - Tabelas criadas: psql -f 04_pipelines_bancos/schemas/create_tables.sql

Uso:
  Terminal 1: python producer_simples.py (ou producer_avancado.py)
  Terminal 2: python 04_pipelines_bancos/pipeline_postgresql.py
"""

import json
import os
from datetime import datetime
from dotenv import load_dotenv
from kafka import KafkaConsumer
import psycopg2
from psycopg2.extras import execute_batch   # insert em lote eficiente

# Carrega as variáveis do arquivo .env
load_dotenv()


# ── Configurações Kafka ───────────────────────────────────────
KAFKA_BROKER   = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC    = "vendas"
CONSUMER_GROUP = "grupo-postgres-writer"

# ── Configurações PostgreSQL ───────────────────────────────────
PG_HOST = os.getenv("POSTGRES_HOST", "localhost")
PG_PORT = os.getenv("POSTGRES_PORT", "5432")
PG_DB   = os.getenv("POSTGRES_DB",   "kafka_demo")
PG_USER = os.getenv("POSTGRES_USER", "postgres")
PG_PASS = os.getenv("POSTGRES_PASSWORD", "postgres123")

# ── Configurações do Pipeline ─────────────────────────────────
BATCH_SIZE = 5    # número de mensagens para acumular antes de inserir


def conectar_postgres() -> psycopg2.extensions.connection:
    """
    Cria e retorna uma conexão com o PostgreSQL.
    Em produção, use um connection pool (ex: psycopg2.pool ou SQLAlchemy).
    """
    return psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DB,
        user=PG_USER,
        password=PG_PASS,
    )


def inserir_batch_postgres(conn, batch: list[dict], consumer) -> bool:
    """
    Insere um lote de mensagens no PostgreSQL de forma atômica.

    Parâmetros:
        conn:     conexão com o PostgreSQL
        batch:    lista de dicts com os dados a inserir
        consumer: KafkaConsumer (para committar offset após sucesso)

    Retorna True se inseriu com sucesso, False caso contrário.
    """
    if not batch:
        return True

    # Query de inserção parametrizada (NUNCA use f-string com dados do usuário!)
    # %s são placeholders — o psycopg2 faz o escape automaticamente
    sql_insert = """
        INSERT INTO vendas_realtime
            (venda_id, produto, quantidade, preco, kafka_offset, kafka_partition, event_timestamp)
        VALUES
            (%(venda_id)s, %(produto)s, %(quantidade)s, %(preco)s,
             %(kafka_offset)s, %(kafka_partition)s, %(event_timestamp)s)
        ON CONFLICT DO NOTHING
    """

    try:
        cursor = conn.cursor()

        # execute_batch é muito mais eficiente que executar um INSERT por vez
        # Envia múltiplos registros em uma única chamada de rede
        execute_batch(cursor, sql_insert, batch, page_size=100)

        # COMMIT da transação — grava permanentemente no banco
        conn.commit()

        # Só commita o offset no Kafka APÓS gravar no banco com sucesso
        # Se o commit do banco falhar, o offset não é commitado
        # → as mensagens serão reprocessadas
        consumer.commit()

        cursor.close()
        return True

    except Exception as e:
        print(f"  ❌ Erro ao inserir no PostgreSQL: {e}")
        conn.rollback()   # desfaz a transação em caso de erro
        return False


def executar_pipeline():
    """Pipeline principal: consome Kafka e grava no PostgreSQL."""

    print("=" * 60)
    print("  PIPELINE: Kafka → PostgreSQL")
    print("=" * 60)
    print(f"  Kafka:      {KAFKA_BROKER} | Topic: {KAFKA_TOPIC}")
    print(f"  PostgreSQL: {PG_HOST}:{PG_PORT}/{PG_DB}")
    print(f"  Batch size: {BATCH_SIZE} mensagens")
    print(f"  (pressione Ctrl+C para parar)")
    print("=" * 60)

    # ── Conexão PostgreSQL ────────────────────────────────────
    try:
        conn = conectar_postgres()
        print("✅ Conectado ao PostgreSQL")
    except Exception as e:
        print(f"❌ Falha ao conectar no PostgreSQL: {e}")
        print("   → Verifique se o Docker está rodando: docker compose up -d")
        return

    # ── Consumer Kafka ────────────────────────────────────────
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        group_id=CONSUMER_GROUP,
        auto_offset_reset="earliest",
        enable_auto_commit=False,      # commit manual: controlamos quando commitar
        value_deserializer=lambda d: json.loads(d.decode("utf-8")),
    )
    print(f"✅ Consumer Kafka conectado | Grupo: {CONSUMER_GROUP}")
    print("\n👂 Aguardando mensagens...\n")

    # Buffer para acumular mensagens antes de inserir em batch
    batch: list[dict] = []
    total_inseridos = 0

    try:
        for mensagem in consumer:
            dado = mensagem.value

            # Prepara o registro para inserção no banco
            # Inclui metadados do Kafka para rastreabilidade
            registro = {
                "venda_id":       dado.get("venda_id"),
                "produto":        dado.get("produto"),
                "quantidade":     dado.get("quantidade"),
                "preco":          dado.get("preco"),
                "kafka_offset":   mensagem.offset,       # rastreabilidade
                "kafka_partition": mensagem.partition,   # rastreabilidade
                "event_timestamp": dado.get("timestamp"),
            }

            batch.append(registro)

            print(
                f"  ← Recebido: Offset {mensagem.offset} | "
                f"{dado.get('produto')} | R$ {dado.get('preco')} | "
                f"Buffer: {len(batch)}/{BATCH_SIZE}"
            )

            # Quando o batch estiver cheio, insere no banco
            if len(batch) >= BATCH_SIZE:
                print(f"\n  💾 Inserindo batch de {len(batch)} registros no PostgreSQL...")
                sucesso = inserir_batch_postgres(conn, batch, consumer)

                if sucesso:
                    total_inseridos += len(batch)
                    print(f"  ✅ Batch inserido | Total acumulado: {total_inseridos} registros\n")
                    batch = []    # limpa o buffer após inserção bem-sucedida
                else:
                    print(f"  ⚠️  Batch falhou — mantendo no buffer para retry\n")

    except KeyboardInterrupt:
        print("\n⛔ Pipeline encerrado pelo usuário")

        # Processa o batch restante antes de sair
        if batch:
            print(f"  💾 Inserindo {len(batch)} registros restantes...")
            sucesso = inserir_batch_postgres(conn, batch, consumer)
            if sucesso:
                total_inseridos += len(batch)
                print("  ✅ Batch final inserido")

    finally:
        consumer.close()
        conn.close()
        print(f"\n📊 Total inserido no PostgreSQL: {total_inseridos} registros")
        print("✅ Pipeline finalizado corretamente")


if __name__ == "__main__":
    executar_pipeline()

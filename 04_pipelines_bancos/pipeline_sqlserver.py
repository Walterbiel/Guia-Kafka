"""
pipeline_sqlserver.py
──────────────────────
Pipeline completo: Kafka → SQL Server em tempo real.

Diferenças em relação ao pipeline PostgreSQL:
  - Usa pyodbc em vez de psycopg2
  - Sintaxe SQL ligeiramente diferente (MERGE ao invés de ON CONFLICT)
  - Driver ODBC precisa estar instalado

Pré-requisitos para SQL Server:
  1. Instalar o driver ODBC:
     - Windows: baixar de https://aka.ms/downloadmsodbcsql
     - Linux: sudo apt install unixodbc-dev msodbcsql18
     - Mac: brew install microsoft/mssql-release/msodbcsql18

  2. Subir SQL Server com Docker (opcional):
     docker run -e "ACCEPT_EULA=Y" -e "SA_PASSWORD=SuaSenha123!" \
       -p 1433:1433 --name sqlserver \
       -d mcr.microsoft.com/mssql/server:2022-latest

  3. Criar o banco e tabelas:
     Use o arquivo schemas/create_tables.sql (versão SQL Server no final)

Uso:
  Terminal 1: python producer_simples.py
  Terminal 2: python 04_pipelines_bancos/pipeline_sqlserver.py
"""

import json
import os
import time
from dotenv import load_dotenv
from kafka import KafkaConsumer
import pyodbc

load_dotenv()


# ── Configurações Kafka ───────────────────────────────────────
KAFKA_BROKER   = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC    = "vendas"
CONSUMER_GROUP = "grupo-sqlserver-writer"

# ── Configurações SQL Server ──────────────────────────────────
SS_HOST   = os.getenv("SQLSERVER_HOST",     "localhost")
SS_PORT   = os.getenv("SQLSERVER_PORT",     "1433")
SS_DB     = os.getenv("SQLSERVER_DB",       "kafka_demo")
SS_USER   = os.getenv("SQLSERVER_USER",     "sa")
SS_PASS   = os.getenv("SQLSERVER_PASSWORD", "SuaSenha123!")

# Driver ODBC instalado na máquina
# Verifique o nome correto com: pyodbc.drivers()
SS_DRIVER = "ODBC Driver 18 for SQL Server"

# ── Configurações do Pipeline ─────────────────────────────────
BATCH_SIZE = 5


def montar_connection_string() -> str:
    """Monta a string de conexão ODBC para SQL Server."""
    return (
        f"DRIVER={{{SS_DRIVER}}};"
        f"SERVER={SS_HOST},{SS_PORT};"
        f"DATABASE={SS_DB};"
        f"UID={SS_USER};"
        f"PWD={SS_PASS};"
        f"TrustServerCertificate=yes;"   # necessário para SQL Server com self-signed cert
        f"Encrypt=yes;"
    )


def conectar_sqlserver() -> pyodbc.Connection:
    """Cria e retorna uma conexão com o SQL Server via ODBC."""
    conn_str = montar_connection_string()
    conn = pyodbc.connect(conn_str, autocommit=False)
    return conn


def inserir_batch_sqlserver(conn: pyodbc.Connection, batch: list[dict], consumer) -> bool:
    """
    Insere um lote de registros no SQL Server.

    Usa MERGE para evitar duplicatas (equivalente ao ON CONFLICT do PostgreSQL).
    O MERGE verifica se o registro já existe e só insere se não existir.
    """
    if not batch:
        return True

    # Sintaxe SQL Server — usa ? como placeholder (não %s como no PostgreSQL)
    sql_merge = """
        MERGE INTO vendas_realtime AS target
        USING (VALUES (?, ?, ?, ?, ?, ?, ?)) AS source
              (venda_id, produto, quantidade, preco,
               kafka_offset, kafka_partition, event_timestamp)
        ON target.venda_id = source.venda_id
            AND target.kafka_partition = source.kafka_partition
            AND target.kafka_offset = source.kafka_offset
        WHEN NOT MATCHED THEN
            INSERT (venda_id, produto, quantidade, preco,
                    kafka_offset, kafka_partition, event_timestamp)
            VALUES (source.venda_id, source.produto, source.quantidade, source.preco,
                    source.kafka_offset, source.kafka_partition, source.event_timestamp);
    """

    try:
        cursor = conn.cursor()

        # Prepara os dados no formato que o pyodbc espera: lista de tuplas
        dados_para_inserir = [
            (
                r["venda_id"],
                r["produto"],
                r["quantidade"],
                r["preco"],
                r["kafka_offset"],
                r["kafka_partition"],
                r["event_timestamp"],
            )
            for r in batch
        ]

        # executemany: envia múltiplos registros de uma vez
        cursor.executemany(sql_merge, dados_para_inserir)

        # Commit da transação
        conn.commit()

        # Só commita o Kafka APÓS sucesso no banco
        consumer.commit()

        cursor.close()
        return True

    except pyodbc.Error as e:
        print(f"  ❌ Erro SQL Server: {e}")
        conn.rollback()
        return False
    except Exception as e:
        print(f"  ❌ Erro inesperado: {e}")
        conn.rollback()
        return False


def executar_pipeline():
    """Pipeline principal: consome Kafka e grava no SQL Server."""

    print("=" * 60)
    print("  PIPELINE: Kafka → SQL Server")
    print("=" * 60)
    print(f"  Kafka:      {KAFKA_BROKER} | Topic: {KAFKA_TOPIC}")
    print(f"  SQL Server: {SS_HOST}:{SS_PORT}/{SS_DB}")
    print(f"  Driver:     {SS_DRIVER}")
    print(f"  (pressione Ctrl+C para parar)")
    print("=" * 60)

    # ── Conexão SQL Server ────────────────────────────────────
    try:
        conn = conectar_sqlserver()
        print("✅ Conectado ao SQL Server")
    except pyodbc.Error as e:
        print(f"❌ Falha ao conectar no SQL Server: {e}")
        print("\n   Verifique:")
        print(f"   1. Driver instalado: {SS_DRIVER}")
        print("   2. SQL Server rodando (Docker ou local)")
        print("   3. Credenciais no .env")
        print(f"\n   Drivers disponíveis: {pyodbc.drivers()}")
        return

    # ── Consumer Kafka ────────────────────────────────────────
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        group_id=CONSUMER_GROUP,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda d: json.loads(d.decode("utf-8")),
    )
    print(f"✅ Consumer Kafka conectado | Grupo: {CONSUMER_GROUP}\n")

    batch: list[dict] = []
    total_inseridos = 0

    try:
        for mensagem in consumer:
            dado = mensagem.value

            registro = {
                "venda_id":       dado.get("venda_id"),
                "produto":        dado.get("produto"),
                "quantidade":     dado.get("quantidade"),
                "preco":          dado.get("preco"),
                "kafka_offset":   mensagem.offset,
                "kafka_partition": mensagem.partition,
                "event_timestamp": dado.get("timestamp"),
            }

            batch.append(registro)

            print(
                f"  ← {dado.get('produto'):12s} | "
                f"R$ {dado.get('preco'):8.2f} | "
                f"Buffer: {len(batch)}/{BATCH_SIZE}"
            )

            if len(batch) >= BATCH_SIZE:
                print(f"\n  💾 Inserindo batch no SQL Server...")
                sucesso = inserir_batch_sqlserver(conn, batch, consumer)

                if sucesso:
                    total_inseridos += len(batch)
                    print(f"  ✅ OK | Total: {total_inseridos} registros\n")
                    batch = []

    except KeyboardInterrupt:
        print("\n⛔ Pipeline encerrado")
        if batch:
            inserir_batch_sqlserver(conn, batch, consumer)
            total_inseridos += len(batch)

    finally:
        consumer.close()
        conn.close()
        print(f"\n📊 Total inserido: {total_inseridos} registros")


if __name__ == "__main__":
    executar_pipeline()

"""
pipeline_delta_lake.py
───────────────────────
Pipeline completo: Kafka → Delta Lake (armazenamento local)

O que é Delta Lake?
  Delta Lake é um formato de tabela open-source criado pela Databricks.
  Ele adiciona funcionalidades de banco de dados em cima de arquivos Parquet:

  - ACID transactions: operações atômicas e consistentes
  - Time travel: consultar versões anteriores dos dados
  - Schema enforcement: rejeita dados com schema errado
  - Compaction: consolida arquivos pequenos automaticamente
  - DML operations: UPDATE, DELETE, MERGE em arquivos Parquet

Vantagens sobre Parquet puro no streaming:
  - Você pode fazer upserts (INSERT + UPDATE) com MERGE
  - Pode desfazer uma escrita que deu errado (versioning)
  - Leitura mais eficiente com Z-ordering e caching

Este pipeline usa a biblioteca `deltalake` (Delta Lake em Python/Rust),
que não depende do Spark — ideal para pipelines leves.

Pré-requisitos:
  - Kafka: cd 02_setup && docker compose up -d
  - Biblioteca: pip install deltalake pandas pyarrow

Uso:
  Terminal 1: python pipeline_delta_lake.py
  Terminal 2: python producer_simples.py
"""

import json
import os
import time
from datetime import datetime
from pathlib import Path
from dotenv import load_dotenv
import pandas as pd
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake
from kafka import KafkaConsumer

load_dotenv()


# ── Configurações Kafka ───────────────────────────────────────
KAFKA_BROKER   = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC    = "vendas"
CONSUMER_GROUP = "grupo-delta-writer"

# ── Configurações Delta Lake ──────────────────────────────────
# Caminho local onde as tabelas Delta serão armazenadas
# Em produção, seria um path S3 ou ADLS: s3://bucket/tabela/
DELTA_BASE_PATH = os.getenv("DELTA_LAKE_PATH", "./delta_lake")
DELTA_TABLE_PATH = f"{DELTA_BASE_PATH}/vendas"

# ── Configurações do Pipeline ─────────────────────────────────
BATCH_SIZE     = 8      # mensagens por operação de escrita
FLUSH_INTERVAL = 20     # segundos máximos entre escritas


# ── Schema da Tabela Delta ────────────────────────────────────
# Definir o schema explicitamente garante que o Delta Lake
# rejeite dados com tipos incorretos (schema enforcement)
SCHEMA_VENDAS = pa.schema([
    pa.field("venda_id",       pa.int64()),
    pa.field("produto",        pa.string()),
    pa.field("quantidade",     pa.int64()),
    pa.field("preco",          pa.float64()),
    pa.field("timestamp",      pa.string()),
    pa.field("kafka_offset",   pa.int64()),
    pa.field("kafka_partition", pa.int32()),
    pa.field("ingestado_em",   pa.string()),
])


def garantir_tabela_delta(caminho: str):
    """
    Garante que o diretório da tabela Delta existe.
    A tabela Delta é criada automaticamente na primeira escrita.
    """
    Path(caminho).mkdir(parents=True, exist_ok=True)
    print(f"  📁 Tabela Delta em: {caminho}")


def batch_para_dataframe(batch: list[dict]) -> pd.DataFrame:
    """
    Converte o batch de mensagens em um pandas DataFrame
    com os tipos corretos para o schema Delta.
    """
    df = pd.DataFrame(batch)

    # Garante que as colunas existam mesmo que o dado venha incompleto
    colunas_esperadas = {
        "venda_id":       0,
        "produto":        "",
        "quantidade":     0,
        "preco":          0.0,
        "timestamp":      "",
        "kafka_offset":   0,
        "kafka_partition": 0,
    }
    for col, valor_padrao in colunas_esperadas.items():
        if col not in df.columns:
            df[col] = valor_padrao

    # Adiciona timestamp de ingestão
    df["ingestado_em"] = datetime.now().isoformat()

    # Converte tipos para garantir compatibilidade com o schema
    df["venda_id"]       = df["venda_id"].astype("int64")
    df["quantidade"]     = df["quantidade"].astype("int64")
    df["preco"]          = df["preco"].astype("float64")
    df["kafka_offset"]   = df["kafka_offset"].astype("int64")
    df["kafka_partition"] = df["kafka_partition"].astype("int32")

    return df[list(colunas_esperadas.keys()) + ["ingestado_em"]]


def escrever_delta(caminho: str, df: pd.DataFrame, modo: str = "append") -> bool:
    """
    Escreve um DataFrame no formato Delta Lake.

    Parâmetros:
        caminho: path local ou S3 da tabela Delta
        df:      DataFrame com os dados
        modo:    'append'    → adiciona registros (streaming)
                 'overwrite' → substitui tudo
                 'error'     → falha se a tabela já existir

    O Delta Lake automaticamente:
      - Cria arquivos Parquet
      - Atualiza o transaction log (_delta_log/)
      - Mantém o histórico de versões
    """
    try:
        write_deltalake(
            caminho,
            df,
            mode=modo,
            schema=SCHEMA_VENDAS,   # valida o schema antes de escrever
        )
        return True
    except Exception as e:
        print(f"  ❌ Erro ao escrever no Delta Lake: {e}")
        return False


def consultar_historico(caminho: str):
    """
    Exibe o histórico de versões da tabela Delta.
    Este é um dos recursos mais poderosos do Delta Lake: time travel!
    """
    try:
        dt = DeltaTable(caminho)
        historico = dt.history()
        print(f"\n  📜 Histórico de versões da tabela Delta:")
        for versao in historico[:5]:  # últimas 5 versões
            print(f"     v{versao.get('version', '?')}: "
                  f"{versao.get('timestamp', '?')} | "
                  f"Operação: {versao.get('operation', '?')}")
    except Exception:
        pass  # tabela ainda não existe


def executar_pipeline():
    """Pipeline principal: Kafka → Delta Lake."""

    print("=" * 65)
    print("  PIPELINE: Kafka → Delta Lake")
    print("=" * 65)
    print(f"  Kafka:       {KAFKA_BROKER} | Topic: {KAFKA_TOPIC}")
    print(f"  Delta Lake:  {DELTA_TABLE_PATH}")
    print(f"  Batch:       {BATCH_SIZE} mensagens ou {FLUSH_INTERVAL}s")
    print(f"  (pressione Ctrl+C para parar)")
    print("=" * 65)

    garantir_tabela_delta(DELTA_TABLE_PATH)

    # ── Consumer Kafka ────────────────────────────────────────
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        group_id=CONSUMER_GROUP,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda d: json.loads(d.decode("utf-8")),
    )
    print(f"✅ Consumer conectado | Grupo: {CONSUMER_GROUP}\n")

    batch: list[dict] = []
    ultimo_flush = time.time()
    escritas = 0
    total_registros = 0

    def flush_batch(motivo: str):
        nonlocal escritas, total_registros

        if not batch:
            return

        df = batch_para_dataframe(batch)
        print(f"\n  💾 Flush ({motivo}): {len(batch)} registros → Delta Lake")

        if escrever_delta(DELTA_TABLE_PATH, df, modo="append"):
            total_registros += len(batch)
            escritas += 1
            consumer.commit()
            print(f"  ✅ Escrito | Versão: {escritas} | Total: {total_registros} registros")
            batch.clear()

    try:
        for mensagem in consumer:
            dado = mensagem.value
            dado["kafka_offset"]    = mensagem.offset
            dado["kafka_partition"] = mensagem.partition

            batch.append(dado)

            print(
                f"  ← {dado.get('produto'):12s} | "
                f"R$ {dado.get('preco'):8.2f} | "
                f"Buffer: {len(batch)}/{BATCH_SIZE}"
            )

            if len(batch) >= BATCH_SIZE:
                flush_batch("batch cheio")
                ultimo_flush = time.time()
            elif time.time() - ultimo_flush > FLUSH_INTERVAL:
                flush_batch("timeout")
                ultimo_flush = time.time()

    except KeyboardInterrupt:
        print("\n⛔ Pipeline encerrado")
        flush_batch("encerramento")
        consultar_historico(DELTA_TABLE_PATH)

    finally:
        consumer.close()
        print(f"\n📊 Resumo: {escritas} escritas | {total_registros} registros")
        print(f"\n💡 Para ler a tabela Delta depois:")
        print(f"   from deltalake import DeltaTable")
        print(f"   dt = DeltaTable('{DELTA_TABLE_PATH}')")
        print(f"   df = dt.to_pandas()")
        print(f"\n   # Time travel — ler versão anterior:")
        print(f"   dt_v1 = DeltaTable('{DELTA_TABLE_PATH}', version=0)")


if __name__ == "__main__":
    executar_pipeline()

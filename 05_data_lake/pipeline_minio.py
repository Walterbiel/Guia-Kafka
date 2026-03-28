"""
pipeline_minio.py
──────────────────
Pipeline completo: Kafka → MinIO (Data Lake em Parquet)

O que é MinIO?
  MinIO é um storage de objetos compatível com a API do Amazon S3.
  Rodando localmente via Docker, ele simula um data lake S3 para
  desenvolvimento e testes.

Por que Parquet?
  - Formato colunar: leitura muito mais rápida para análises
  - Compressão eficiente: 3-5x menor que JSON/CSV
  - Schema embutido: o arquivo "sabe" os tipos de cada coluna
  - Suporte nativo em Pandas, Spark, DuckDB, Athena, etc.

Estratégia de escrita:
  - Acumula mensagens em buffer (micro-batch)
  - A cada N mensagens ou X segundos, escreve um arquivo Parquet
  - Organiza no MinIO por data: datalake/vendas/ano=2024/mes=01/dia=15/
  - Esta organização é chamada de "partition pruning" — permite ler
    apenas os dados do período que você precisa

Pré-requisitos:
  - Kafka: cd 02_setup && docker compose up -d
  - MinIO: cd 05_data_lake && docker compose -f docker-compose-minio.yml up -d

Uso:
  Terminal 1: python pipeline_minio.py
  Terminal 2: python producer_simples.py
"""

import json
import os
import io
import time
from datetime import datetime
from dotenv import load_dotenv
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from kafka import KafkaConsumer
from minio import Minio
from minio.error import S3Error

load_dotenv()


# ── Configurações Kafka ───────────────────────────────────────
KAFKA_BROKER   = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC    = "vendas"
CONSUMER_GROUP = "grupo-minio-writer"

# ── Configurações MinIO ───────────────────────────────────────
MINIO_ENDPOINT   = os.getenv("MINIO_ENDPOINT",   "localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
MINIO_BUCKET     = os.getenv("MINIO_BUCKET",     "datalake")

# ── Configurações do Pipeline ─────────────────────────────────
BATCH_SIZE     = 10     # número de mensagens por arquivo Parquet
FLUSH_INTERVAL = 30     # força escrita após 30 segundos mesmo com batch pequeno


def conectar_minio() -> Minio:
    """Cria e retorna um cliente MinIO."""
    return Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY,
        secure=False,    # False para HTTP local (True para HTTPS em produção)
    )


def garantir_bucket(cliente: Minio, bucket: str):
    """Cria o bucket se ele não existir."""
    if not cliente.bucket_exists(bucket):
        cliente.make_bucket(bucket)
        print(f"  ✅ Bucket '{bucket}' criado no MinIO")
    else:
        print(f"  ✅ Bucket '{bucket}' já existe")


def gerar_caminho_parquet(topic: str) -> str:
    """
    Gera o caminho do arquivo Parquet no formato de particionamento por data.

    Exemplo de saída:
      vendas/ano=2024/mes=01/dia=15/vendas_20240115_143052.parquet

    Este padrão é chamado de Hive Partitioning e é compatível com:
      - Apache Spark
      - AWS Athena
      - Presto / Trino
      - DuckDB
    """
    agora = datetime.now()
    return (
        f"{topic}/"
        f"ano={agora.year}/"
        f"mes={agora.month:02d}/"
        f"dia={agora.day:02d}/"
        f"{topic}_{agora.strftime('%Y%m%d_%H%M%S')}.parquet"
    )


def batch_para_parquet(batch: list[dict]) -> bytes:
    """
    Converte um batch de dicts em bytes Parquet.

    Fluxo:
      list[dict] → pandas DataFrame → pyarrow Table → bytes Parquet
    """
    # Cria um DataFrame pandas com as mensagens
    df = pd.DataFrame(batch)

    # Adiciona coluna de timestamp de ingestão
    df["ingestado_em"] = datetime.now().isoformat()

    # Converte para tabela PyArrow (mais eficiente que pandas direto)
    tabela = pa.Table.from_pandas(df)

    # Serializa para bytes Parquet em memória
    buffer = io.BytesIO()
    pq.write_table(
        tabela,
        buffer,
        compression="snappy",   # compressão rápida e eficiente
    )
    buffer.seek(0)  # volta ao início para leitura

    return buffer.getvalue()


def salvar_no_minio(cliente: Minio, bucket: str, caminho: str, dados_parquet: bytes) -> bool:
    """
    Salva os bytes Parquet no MinIO.

    Parâmetros:
        cliente:        cliente MinIO
        bucket:         nome do bucket
        caminho:        caminho do arquivo dentro do bucket
        dados_parquet:  bytes do arquivo Parquet

    Retorna True se salvou com sucesso.
    """
    try:
        # Cria um stream de bytes para o cliente MinIO
        stream = io.BytesIO(dados_parquet)
        tamanho = len(dados_parquet)

        # put_object: equivalente ao s3.put_object() do boto3
        cliente.put_object(
            bucket_name=bucket,
            object_name=caminho,
            data=stream,
            length=tamanho,
            content_type="application/octet-stream",
        )
        return True
    except S3Error as e:
        print(f"  ❌ Erro ao salvar no MinIO: {e}")
        return False


def executar_pipeline():
    """Pipeline principal: Kafka → MinIO."""

    print("=" * 65)
    print("  PIPELINE: Kafka → MinIO (Data Lake em Parquet)")
    print("=" * 65)
    print(f"  Kafka:  {KAFKA_BROKER} | Topic: {KAFKA_TOPIC}")
    print(f"  MinIO:  http://{MINIO_ENDPOINT} | Bucket: {MINIO_BUCKET}")
    print(f"  Batch:  {BATCH_SIZE} mensagens ou {FLUSH_INTERVAL}s")
    print(f"  Console MinIO: http://localhost:9001")
    print(f"  (pressione Ctrl+C para parar)")
    print("=" * 65)

    # ── Conexão MinIO ─────────────────────────────────────────
    try:
        minio_client = conectar_minio()
        garantir_bucket(minio_client, MINIO_BUCKET)
    except Exception as e:
        print(f"❌ Falha ao conectar no MinIO: {e}")
        print("   → Execute: docker compose -f 05_data_lake/docker-compose-minio.yml up -d")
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
    print(f"✅ Consumer conectado\n")

    batch: list[dict] = []
    ultimo_flush = time.time()
    arquivos_escritos = 0
    total_registros = 0

    def flush_batch(motivo: str):
        """Escreve o batch atual no MinIO."""
        nonlocal arquivos_escritos, total_registros

        if not batch:
            return

        caminho = gerar_caminho_parquet(KAFKA_TOPIC)
        dados_parquet = batch_para_parquet(batch)
        tamanho_kb = len(dados_parquet) / 1024

        print(f"\n  💾 Flush ({motivo}): {len(batch)} registros → {caminho}")
        print(f"     Tamanho Parquet: {tamanho_kb:.1f} KB")

        if salvar_no_minio(minio_client, MINIO_BUCKET, caminho, dados_parquet):
            total_registros += len(batch)
            arquivos_escritos += 1
            consumer.commit()
            print(f"  ✅ Arquivo salvo | Total: {arquivos_escritos} arquivos, {total_registros} registros")
            batch.clear()

    try:
        for mensagem in consumer:
            dado = mensagem.value

            # Enriquece o dado com metadados do Kafka
            dado["_kafka_offset"]    = mensagem.offset
            dado["_kafka_partition"] = mensagem.partition

            batch.append(dado)

            print(
                f"  ← {dado.get('produto'):12s} | "
                f"R$ {dado.get('preco'):8.2f} | "
                f"Buffer: {len(batch)}/{BATCH_SIZE}"
            )

            # Flush por tamanho do batch
            if len(batch) >= BATCH_SIZE:
                flush_batch("batch cheio")
                ultimo_flush = time.time()

            # Flush por tempo (mesmo com batch pequeno)
            elif time.time() - ultimo_flush > FLUSH_INTERVAL:
                flush_batch("timeout")
                ultimo_flush = time.time()

    except KeyboardInterrupt:
        print("\n⛔ Pipeline encerrado")
        flush_batch("encerramento")

    finally:
        consumer.close()
        print(f"\n📊 Resumo: {arquivos_escritos} arquivos | {total_registros} registros")
        print(f"   Visualize em: http://localhost:9001 (login: minioadmin/minioadmin)")


if __name__ == "__main__":
    executar_pipeline()

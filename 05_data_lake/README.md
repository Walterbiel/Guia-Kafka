# Módulo 05 — Kafka → Data Lake

## O Que é um Data Lake?

Um **data lake** é um repositório centralizado que armazena dados brutos em qualquer formato (JSON, Parquet, CSV, imagens, etc.), em grande volume, para análise posterior.

Diferente de um banco de dados:
- Não tem schema rígido (schema-on-read)
- Armazena dados brutos sem transformação
- Escala horizontalmente de forma barata
- Ideal para dados históricos e análises

## Parquet vs JSON/CSV

| Característica | Parquet | JSON | CSV |
|----------------|---------|------|-----|
| Formato | Colunar | Linha | Linha |
| Compressão | Alta | Baixa | Baixa |
| Leitura por coluna | Muito rápida | Lenta | Lenta |
| Schema embutido | Sim | Não | Não |
| Ideal para | Analytics | APIs | Simples |

## Como Executar

```bash
# 1. Suba Kafka e MinIO
cd 02_setup && docker compose up -d && cd ..
cd 05_data_lake && docker compose -f docker-compose-minio.yml up -d && cd ..

# 2. Terminal 1 — Pipeline MinIO
python 05_data_lake/pipeline_minio.py

# 3. Terminal 2 — Pipeline Delta Lake
python 05_data_lake/pipeline_delta_lake.py

# 4. Terminal 3 — Produtor
python 03_producers_consumers/producer_simples.py
```

## Estrutura no MinIO (Hive Partitioning)

```
datalake/
└── vendas/
    └── ano=2024/
        └── mes=01/
            └── dia=15/
                ├── vendas_20240115_143052.parquet
                └── vendas_20240115_143122.parquet
```

## Ler os Dados Depois

```python
# Ler Parquet do MinIO com pandas
import boto3
import pandas as pd

s3 = boto3.client("s3", endpoint_url="http://localhost:9000",
                  aws_access_key_id="minioadmin",
                  aws_secret_access_key="minioadmin")

# Listar arquivos
objetos = s3.list_objects_v2(Bucket="datalake", Prefix="vendas/ano=2024/")

# Ler Delta Lake local
from deltalake import DeltaTable
dt = DeltaTable("./delta_lake/vendas")
df = dt.to_pandas()
print(df.head())

# Time travel — versão anterior
dt_v0 = DeltaTable("./delta_lake/vendas", version=0)
df_v0 = dt_v0.to_pandas()
```

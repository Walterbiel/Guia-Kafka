# Módulo 04 — Pipelines Kafka → Bancos de Dados

## Arquitetura

```
Producer Python
     │
     ▼ (JSON)
Topic: vendas
     │
     ├─► Consumer Group "grupo-postgres-writer" → PostgreSQL
     │
     └─► Consumer Group "grupo-sqlserver-writer" → SQL Server
```

Cada consumer group é **independente** — eles leem o topic do próprio offset, sem interferência mútua. O mesmo dado pode ser gravado nos dois bancos simultaneamente.

## Como Executar

### PostgreSQL

```bash
# 1. Suba os containers
cd 02_setup && docker compose up -d && cd ..

# 2. Crie as tabelas
docker exec -i postgres psql -U postgres -d kafka_demo \
  < 04_pipelines_bancos/schemas/create_tables.sql

# 3. Terminal 1 — inicie o pipeline
python 04_pipelines_bancos/pipeline_postgresql.py

# 4. Terminal 2 — publique mensagens
python 03_producers_consumers/producer_simples.py

# 5. Verifique os dados no banco
docker exec -it postgres psql -U postgres -d kafka_demo \
  -c "SELECT * FROM vendas_realtime ORDER BY id DESC LIMIT 10;"
```

### SQL Server

```bash
# 1. Suba o SQL Server com Docker
docker run -e "ACCEPT_EULA=Y" -e "SA_PASSWORD=SuaSenha123!" \
  -p 1433:1433 --name sqlserver \
  -d mcr.microsoft.com/mssql/server:2022-latest

# 2. Instale o driver ODBC (Windows)
# Baixe em: https://aka.ms/downloadmsodbcsql

# 3. Configure o .env com as credenciais

# 4. Execute o pipeline
python 04_pipelines_bancos/pipeline_sqlserver.py
```

## Conceito: At-Least-Once Delivery

Estes pipelines usam a estratégia **at-least-once** (pelo menos uma vez):

```
1. Consome mensagem do Kafka
2. Tenta gravar no banco
3. Se OK → commita offset no Kafka
4. Se FALHOU → NÃO commita → mensagem será reprocessada
```

**Implicação:** Em caso de falha entre os passos 2 e 3, a mensagem pode ser inserida duas vezes. Por isso o SQL usa `ON CONFLICT DO NOTHING` (PostgreSQL) e `MERGE` (SQL Server) para evitar duplicatas.

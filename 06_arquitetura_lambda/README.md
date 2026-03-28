# Módulo 06 — Arquitetura Lambda

## O Que é Arquitetura Lambda?

A Arquitetura Lambda é um padrão de design para sistemas de big data que resolve o problema de precisar de **dados em tempo real** E **análise histórica completa** ao mesmo tempo.

Proposta por Nathan Marz (criador do Apache Storm), ela divide o processamento em **três camadas**:

```
                    DADOS (via Kafka)
                          │
            ┌─────────────┴──────────────┐
            │                            │
            ▼                            ▼
    ┌──────────────┐            ┌──────────────────┐
    │  SPEED LAYER │            │   BATCH LAYER    │
    │  (Camada de  │            │  (Camada Batch)  │
    │  Velocidade) │            │                  │
    │              │            │  Processa TUDO   │
    │  Processa    │            │  desde o início  │
    │  dados NOVOS │            │  Resultados      │
    │  em segundos │            │  completos e     │
    │              │            │  precisos        │
    └──────┬───────┘            └───────┬──────────┘
           │                            │
           └─────────────┬──────────────┘
                         │
                         ▼
                ┌─────────────────┐
                │  SERVING LAYER  │
                │ (Camada Serviço)│
                │                 │
                │  Combina ambas  │
                │  Responde       │
                │  consultas      │
                └─────────────────┘
```

## As Três Camadas em Detalhes

### 1. Batch Layer (Camada Batch)
- Processa **todos os dados históricos** de forma completa
- Roda periodicamente (ex: a cada hora, a cada dia)
- Produz resultados **altamente precisos** mas com latência (horas/dias)
- Armazena em: Delta Lake, Parquet, Data Warehouse
- Exemplos: relatório diário de vendas, modelo de ML, agregações históricas

### 2. Speed Layer (Camada de Velocidade)
- Processa apenas os **dados recentes** (últimos minutos/horas)
- Roda em **tempo real** (segundos de latência)
- Resultados **aproximados** ou **parciais** (só o que chegou recentemente)
- Armazena em: Redis, PostgreSQL, tabela de memória
- Exemplos: contador de vendas da última hora, alertas em tempo real

### 3. Serving Layer (Camada de Serviço)
- **Combina** os resultados das duas camadas
- Responde às consultas dos usuários
- Mantém os dados de ambas as fontes atualizados
- Exemplos: dashboard que mostra dados do dia todo (batch) + últimos minutos (speed)

## Quando Usar Lambda?

| Cenário | Use Lambda? |
|---------|------------|
| Precisa de real-time + histórico completo | ✅ Sim |
| Quer tolerância a falhas na speed layer | ✅ Sim |
| Equipe pequena, sistema simples | ❌ Não (use Kappa) |
| Só precisa de real-time, sem histórico | ❌ Não |

## Desvantagens da Lambda

- **Complexidade**: manter dois sistemas (batch + streaming)
- **Código duplicado**: lógica de negócio precisa ser implementada duas vezes
- **Operação mais cara**: mais infraestrutura para gerenciar

Por isso muitas empresas estão migrando para a Arquitetura Kappa (Módulo 07).

## Como Executar os Exemplos

```bash
# Terminal 1 — Speed Layer (tempo real)
python 06_arquitetura_lambda/speed_layer.py

# Terminal 2 — Batch Layer (histórico)
python 06_arquitetura_lambda/batch_layer.py

# Terminal 3 — Serving Layer (consultas)
python 06_arquitetura_lambda/serving_layer.py

# Terminal 4 — Produtor de dados
python 03_producers_consumers/producer_simples.py
```

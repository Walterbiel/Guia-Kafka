# Módulo 03 — Producers e Consumers em Python

## Sequência de Aprendizado

```
1. producer_simples.py     → Enviar mensagens básicas
2. consumer_simples.py     → Ler mensagens básicas
3. producer_avancado.py    → Chaves, callbacks, idempotência
4. consumer_avancado.py    → Commit manual de offset
5. consumer_group.py       → Múltiplos workers em paralelo
```

## Como Testar

```bash
# Teste 1 — Básico
# Terminal 1:
python consumer_simples.py

# Terminal 2:
python producer_simples.py

# Teste 2 — Avançado
# Terminal 1:
python consumer_avancado.py

# Terminal 2:
python producer_avancado.py

# Teste 3 — Consumer Group
# Primeiro crie o topic com 4 partições:
docker exec -it kafka kafka-topics \
  --bootstrap-server localhost:9092 \
  --create --topic pedidos-multi --partitions 4 --replication-factor 1

# Depois suba múltiplos workers:
python consumer_group.py --workers 3
```

## Diagrama do Fluxo

```
producer_simples.py
      │
      ▼ (mensagens JSON)
  Topic: vendas
  ┌─────────────────────────┐
  │ Partição 0              │
  │ Partição 1              │
  │ Partição 2              │
  └─────────────────────────┘
      │
      ▼
consumer_simples.py
(lê e exibe no terminal)
```

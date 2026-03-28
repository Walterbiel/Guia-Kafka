# Projeto 01 — E-commerce em Real-Time

## Visão Geral

Simula um sistema de e-commerce completo onde pedidos são publicados no Kafka e processados por dois consumers independentes em paralelo.

```
producer_pedidos.py
       │
       ▼ (JSON com dados do pedido)
Topic: ecommerce-pedidos
       │
       ├─► Consumer Group "grupo-ecommerce-db"   → PostgreSQL
       │   consumer_pedidos_db.py
       │
       └─► Consumer Group "grupo-ecommerce-lake" → Delta Lake
           consumer_pedidos_lake.py
```

## Como Executar

```bash
# Terminal 1 — Consumer PostgreSQL
python 08_projetos_praticos/projeto_01_ecommerce/consumer_pedidos_db.py

# Terminal 2 — Consumer Delta Lake
python 08_projetos_praticos/projeto_01_ecommerce/consumer_pedidos_lake.py

# Terminal 3 — Producer (gera pedidos)
python 08_projetos_praticos/projeto_01_ecommerce/producer_pedidos.py
```

## O Que Observar

1. Os dois consumers recebem os **mesmos pedidos** de forma independente
2. O PostgreSQL serve para **consultas transacionais** (ex: status do pedido)
3. O Delta Lake serve para **análises históricas** (ex: relatório mensal de vendas)
4. Se um consumer cair e voltar, ele retoma **de onde parou** (offset)

## Consultas Úteis no PostgreSQL

```sql
-- Total de vendas por produto
SELECT produto_nome, COUNT(*) as pedidos, SUM(valor_total) as receita
FROM pedidos_ecommerce
GROUP BY produto_nome
ORDER BY receita DESC;

-- Pedidos por forma de pagamento
SELECT forma_pagamento, COUNT(*) as total
FROM pedidos_ecommerce
GROUP BY forma_pagamento;

-- Últimos 10 pedidos
SELECT pedido_id, cliente_nome, produto_nome, valor_total, processado_em
FROM pedidos_ecommerce
ORDER BY processado_em DESC
LIMIT 10;
```

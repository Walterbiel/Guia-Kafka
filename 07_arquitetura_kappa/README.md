# Módulo 07 — Arquitetura Kappa

## O Que é Arquitetura Kappa?

A Arquitetura Kappa foi proposta por Jay Kreps (co-criador do Kafka) como uma **simplificação da Arquitetura Lambda**.

A ideia central é: **se o Kafka armazena todos os eventos de forma durável e ordenada, por que precisamos de uma Batch Layer separada?**

Com o Kafka configurado com retenção longa (dias, semanas, meses), podemos:
1. Processar dados em tempo real (streaming)
2. Reprocessar dados históricos **fazendo replay do Kafka do início**

```
ARQUITETURA KAPPA

Dados → Kafka (log imutável, retido por longo período)
              │
              ▼
        Stream Processing
        (sempre streaming, nunca batch)
              │
         ┌────┴────┐
         │         │
         ▼         ▼
    Resultado   Reprocessamento
    atual       (replay do offset 0)
```

## Lambda vs Kappa

| Aspecto | Lambda | Kappa |
|---------|--------|-------|
| Complexidade | Alta (2 sistemas) | Baixa (1 sistema) |
| Código duplicado | Sim | Não |
| Reprocessamento | Batch job separado | Replay do Kafka |
| Latência de resultados | Batch: horas, Speed: segundos | Segundos (tudo streaming) |
| Custo | Maior | Menor |
| Casos de uso | Batch + Real-time | Principalmente real-time |

## Quando Usar Kappa?

**USE Kappa quando:**
- O processamento em streaming cobre todos os seus casos de uso
- Você quer arquitetura mais simples e fácil de manter
- O Kafka pode reter os dados pelo tempo necessário para reprocessamento

**USE Lambda quando:**
- Você tem requisitos batch que são muito complexos para streaming
- Você precisa de processamento histórico de dados externos ao Kafka
- O time já tem expertise em batch (Spark, etc.)

## O Reprocessamento (Replay)

O superpoder da Kappa é o **replay**:

```
Situação: você descobriu um bug na lógica de processamento
          que afetou os últimos 3 dias de dados.

Solução na Lambda: rodar o batch job → horas de espera
                   e ainda assim os dados do speed layer ficam errados

Solução na Kappa: criar um NOVO consumer group
                  que lê o Kafka desde o offset correspondente a 3 dias atrás
                  → processa com a lógica corrigida → resultado correto em minutos
```

## Como Executar

```bash
# Terminal 1 — Pipeline Kappa em tempo real
python 07_arquitetura_kappa/kappa_pipeline.py

# Terminal 2 — Produtor
python 03_producers_consumers/producer_simples.py

# Para reprocessar (simular correção de bug):
python 07_arquitetura_kappa/reprocessamento.py
```

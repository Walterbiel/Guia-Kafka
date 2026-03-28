# Projeto 02 — Processamento de Logs em Real-Time

## Visão Geral

Simula uma arquitetura de observabilidade onde logs de múltiplos serviços chegam via Kafka e são triados em tempo real.

```
Serviços da Aplicação (API, Auth, Payment...)
                │
                ▼ (eventos de log)
        Topic: app-logs
                │
                ▼
consumer_logs_alertas.py
    ├── DEBUG/INFO  → descarta
    ├── WARNING     → registra
    ├── ERROR       → registra + alerta
    │               + detecta "error storm"
    └── CRITICAL    → alerta urgente imediato
```

## Como Executar

```bash
# Terminal 1 — Consumer de alertas
python 08_projetos_praticos/projeto_02_logs_realtime/consumer_logs_alertas.py

# Terminal 2 — Producer de logs
python 08_projetos_praticos/projeto_02_logs_realtime/producer_logs.py
```

## Funcionalidade: Error Storm Detection

Se um serviço gera 3+ errors em 60 segundos, o sistema detecta um possível problema sistêmico e dispara um alerta especial.

Em produção, isso seria integrado com:
- Slack (webhook)
- PagerDuty (incidente automático)
- Prometheus AlertManager

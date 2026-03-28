"""
consumer_logs_alertas.py — Projeto 02: Logs em Real-Time
──────────────────────────────────────────────────────────
Consumer que processa logs do Kafka e dispara alertas para logs críticos.

Lógica:
  - DEBUG/INFO    → descarta (não precisamos guardar tudo)
  - WARNING       → registra no arquivo de auditoria
  - ERROR         → registra + alerta no terminal
  - CRITICAL      → registra + alerta urgente + contagem de incidentes

Em produção:
  - O "alerta no terminal" seria um webhook do Slack, PagerDuty, email, SMS
  - O "arquivo de auditoria" seria o Elasticsearch ou um banco de dados

Uso:
  Terminal 1: python consumer_logs_alertas.py
  Terminal 2: python producer_logs.py
"""

import json
import time
from collections import defaultdict, deque
from datetime import datetime
from kafka import KafkaConsumer


KAFKA_BROKER   = "localhost:9092"
TOPIC          = "app-logs"
CONSUMER_GROUP = "grupo-logs-alertas"

# Janela para detecção de padrões (ex: 5 errors no mesmo serviço em 60s)
JANELA_SEGUNDOS = 60
LIMITE_ERRORS_POR_SERVICO = 3   # alerta se um serviço tiver >= 3 errors em 1 minuto

# Histórico de eventos por serviço (para detecção de padrões)
historico_errors: dict = defaultdict(deque)

# Contadores globais
contadores = defaultdict(int)
incidentes_criticos = 0


def detectar_storm_de_errors(servico: str) -> bool:
    """
    Detecta se um serviço está com muitos errors em curto tempo.
    Isso pode indicar um problema grave (ex: banco de dados caiu).
    """
    agora = time.time()
    fila = historico_errors[servico]

    # Remove errors antigos (fora da janela)
    while fila and agora - fila[0] > JANELA_SEGUNDOS:
        fila.popleft()

    # Adiciona o error atual
    fila.append(agora)

    # Verifica se passou do limite
    return len(fila) >= LIMITE_ERRORS_POR_SERVICO


def processar_log(dado: dict, offset: int):
    """
    Processa um log e decide a ação baseada no nível.
    """
    global incidentes_criticos

    nivel   = dado.get("nivel", "INFO")
    servico = dado.get("servico", "desconhecido")
    msg     = dado.get("mensagem", "")
    ts      = dado.get("timestamp", "")

    contadores[nivel] += 1

    if nivel in ("DEBUG", "INFO"):
        # Descarta logs de baixo nível (não precisamos de todos)
        return

    elif nivel == "WARNING":
        print(f"  🟡 [WARNING] {servico:22s} | {msg[:70]}")

    elif nivel == "ERROR":
        print(f"  🔴 [ERROR  ] {servico:22s} | {msg[:70]}")
        print(f"      Offset: {offset} | Timestamp: {ts}")

        # Verifica se é um storm de errors
        if detectar_storm_de_errors(servico):
            print(f"\n  ⚠️  ATENÇÃO: {servico} teve {LIMITE_ERRORS_POR_SERVICO}+ errors")
            print(f"      em {JANELA_SEGUNDOS}s — possível problema crítico!\n")
            # Aqui seria: enviar alerta para Slack/PagerDuty

    elif nivel == "CRITICAL":
        incidentes_criticos += 1
        print()
        print(f"  🚨🚨🚨 ALERTA CRÍTICO #{incidentes_criticos} 🚨🚨🚨")
        print(f"  Serviço:   {servico}")
        print(f"  Mensagem:  {msg}")
        print(f"  Timestamp: {ts}")
        print(f"  Trace ID:  {dado.get('trace_id', 'N/A')}")
        print()
        # Em produção: PagerDuty.create_incident(), send_slack_message(), send_sms()


def exibir_resumo():
    """Exibe resumo dos logs processados."""
    total = sum(contadores.values())
    print(f"\n  📊 Resumo: {total} logs processados | "
          f"W={contadores['WARNING']} | "
          f"E={contadores['ERROR']} | "
          f"C={contadores['CRITICAL']}")


consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=KAFKA_BROKER,
    group_id=CONSUMER_GROUP,
    auto_offset_reset="latest",   # só logs novos (não queremos logs antigos)
    enable_auto_commit=True,
    value_deserializer=lambda d: json.loads(d.decode("utf-8")),
)

print("=" * 65)
print("  📋 LOG ALERTAS CONSUMER INICIADO")
print(f"  Topic: {TOPIC} | Grupo: {CONSUMER_GROUP}")
print(f"  Alertas para: WARNING, ERROR, CRITICAL")
print(f"  Storm detection: {LIMITE_ERRORS_POR_SERVICO} errors em {JANELA_SEGUNDOS}s")
print(f"  (Ctrl+C para parar)")
print("=" * 65)
print()

try:
    for mensagem in consumer:
        processar_log(mensagem.value, mensagem.offset)

except KeyboardInterrupt:
    exibir_resumo()
    print(f"  Incidentes críticos detectados: {incidentes_criticos}")
    print("⛔ Consumer de logs encerrado")
finally:
    consumer.close()

"""
producer_logs.py — Projeto 02: Processamento de Logs em Real-Time
──────────────────────────────────────────────────────────────────
Simula uma aplicação gerando logs de diferentes níveis (INFO, WARNING, ERROR, CRITICAL).

Cenário real:
  Microsserviços, APIs e aplicações geram logs constantemente.
  Em vez de gravar logs em arquivos ou banco direto, publicamos no Kafka.
  O consumer decide o que fazer com cada nível de log:
  - INFO/DEBUG    → apenas armazena
  - WARNING       → armazena + registra no banco
  - ERROR/CRITICAL → armazena + alerta imediato

Uso:
  python producer_logs.py
"""

import json
import time
import random
from kafka import KafkaProducer
from faker import Faker

fake = Faker()

KAFKA_BROKER = "localhost:9092"
TOPIC = "app-logs"

# Simula diferentes serviços da aplicação
SERVICOS = ["api-gateway", "auth-service", "payment-service",
            "inventory-service", "notification-service", "user-service"]

# Mensagens de log por nível
MENSAGENS = {
    "DEBUG":    ["Query executada em {ms}ms", "Cache hit para chave {key}",
                 "Conexão estabelecida com {host}"],
    "INFO":     ["Requisição processada com sucesso", "Usuário {user} autenticado",
                 "Pedido {id} criado", "Email enviado para {email}"],
    "WARNING":  ["Tempo de resposta elevado: {ms}ms", "Taxa de erros acima de 5%",
                 "Tentativa de login inválida para {user}", "Cache miss — consultando banco"],
    "ERROR":    ["Falha ao conectar no banco de dados", "Timeout na chamada externa: {url}",
                 "Erro ao processar pagamento: {msg}", "Serviço {svc} indisponível"],
    "CRITICAL": ["SISTEMA FORA DO AR", "Banco de dados inacessível por 30 segundos",
                 "Disco cheio no servidor {host}", "Vazamento de memória detectado"],
}

# Probabilidade de cada nível de log
DISTRIBUICAO = [
    ("DEBUG",    0.10),
    ("INFO",     0.65),
    ("WARNING",  0.15),
    ("ERROR",    0.08),
    ("CRITICAL", 0.02),
]

def escolher_nivel():
    """Escolhe um nível de log baseado na distribuição de probabilidade."""
    r = random.random()
    acumulado = 0
    for nivel, prob in DISTRIBUICAO:
        acumulado += prob
        if r <= acumulado:
            return nivel
    return "INFO"

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

print("📋 LOG PRODUCER INICIADO")
print(f"   Topic: {TOPIC}")
print(f"   Distribuição: DEBUG=10% | INFO=65% | WARNING=15% | ERROR=8% | CRITICAL=2%")
print(f"   (Ctrl+C para parar)\n")

log_id = 1

try:
    while True:
        servico = random.choice(SERVICOS)
        nivel   = escolher_nivel()

        # Preenche placeholders na mensagem
        msg_template = random.choice(MENSAGENS[nivel])
        mensagem_texto = msg_template.format(
            ms=random.randint(50, 5000),
            key=fake.uuid4()[:8],
            host=fake.hostname(),
            user=fake.user_name(),
            id=fake.uuid4()[:8],
            email=fake.email(),
            url=fake.url(),
            msg=fake.sentence(nb_words=5),
            svc=random.choice(SERVICOS),
        )

        log_evento = {
            "log_id":    log_id,
            "servico":   servico,
            "nivel":     nivel,
            "mensagem":  mensagem_texto,
            "host":      fake.ipv4(),
            "trace_id":  fake.uuid4(),
            "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S"),
        }

        # Usa o serviço como chave → logs do mesmo serviço ficam ordenados
        future = producer.send(topic=TOPIC, key=servico, value=log_evento)
        future.get(timeout=5)

        # Exibe com cor por nível
        icone = {"DEBUG": "🔵", "INFO": "⚪", "WARNING": "🟡", "ERROR": "🔴", "CRITICAL": "🚨"}.get(nivel, "⚪")
        print(f"  {icone} [{nivel:8s}] {servico:22s} | {mensagem_texto[:60]}")

        log_id += 1
        # Logs chegam rápido
        time.sleep(random.uniform(0.1, 0.5))

except KeyboardInterrupt:
    print(f"\n⛔ Producer de logs encerrado | {log_id - 1} logs gerados")
finally:
    producer.flush()
    producer.close()

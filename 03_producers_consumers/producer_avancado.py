"""
producer_avancado.py
─────────────────────
Producer com configurações avançadas:
  - Chave de particionamento (key)
  - Callback de confirmação/erro
  - Configurações de performance e confiabilidade
  - Idempotência (evita duplicatas em caso de retry)
  - Compressão de mensagens

O que este arquivo demonstra:
  - Diferença entre envio síncrono e assíncrono
  - Como usar chaves para garantir ordenação por entidade
  - Como tratar erros de envio
  - Configurações para produção

Uso:
  python producer_avancado.py
"""

import json
import time
import random
from kafka import KafkaProducer
from kafka.errors import KafkaError


# ── Configurações ─────────────────────────────────────────────
KAFKA_BROKER = "localhost:9092"
TOPIC        = "pedidos"


# ── Callbacks ─────────────────────────────────────────────────

def ao_enviar_com_sucesso(metadata):
    """
    Chamada automaticamente quando uma mensagem é confirmada pelo broker.
    metadata contém: topic, partition, offset, timestamp
    """
    print(
        f"  ✅ Confirmado → Topic: {metadata.topic} | "
        f"Partição: {metadata.partition} | "
        f"Offset: {metadata.offset}"
    )


def ao_ter_erro(exception):
    """
    Chamada automaticamente quando ocorre erro no envio.
    Aqui você pode logar, alertar, salvar em dead-letter queue, etc.
    """
    print(f"  ❌ ERRO no envio: {exception}")


# ── Criação do Producer Avançado ──────────────────────────────
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,

    # ── Serialização ─────────────────────────────────────────
    # key_serializer: converte a chave (string) → bytes
    key_serializer=lambda k: k.encode("utf-8") if k else None,
    # value_serializer: converte o dict → JSON → bytes
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),

    # ── Confiabilidade ────────────────────────────────────────
    # acks='all': aguarda confirmação de TODAS as réplicas ISR
    # Mais lento, mas mais seguro — recomendado para dados importantes
    acks="all",

    # Número de tentativas em caso de falha temporária
    retries=3,

    # Tempo de espera entre tentativas (ms)
    retry_backoff_ms=300,

    # ── Idempotência ──────────────────────────────────────────
    # enable_idempotence=True garante que cada mensagem seja gravada
    # EXATAMENTE UMA VEZ mesmo com retries
    # Requer: acks='all', retries > 0
    enable_idempotence=True,

    # ── Performance ───────────────────────────────────────────
    # linger_ms: aguarda até X ms para acumular mensagens em batch
    # 0 = envia imediatamente | 5-100 = melhor throughput
    linger_ms=5,

    # batch_size: tamanho máximo do batch antes de enviar (bytes)
    batch_size=16384,  # 16 KB

    # compression_type: comprime as mensagens antes de enviar
    # Opções: None, 'gzip', 'snappy', 'lz4', 'zstd'
    # 'snappy' é um bom equilíbrio entre velocidade e compressão
    compression_type="gzip",
)

print(f"✅ Producer avançado conectado")
print(f"📤 Publicando pedidos no topic '{TOPIC}'")
print(f"   Com chave → mesmo cliente sempre vai para mesma partição")
print("-" * 60)

# ── Envio com Chave (key) ──────────────────────────────────────
# A CHAVE é fundamental para:
#   1. Particionamento determinístico: mesmo cliente → mesma partição
#   2. Ordenação garantida: pedidos do mesmo cliente ficam em ordem
#   3. Locality: facilita joins e agregações por chave

clientes = ["cliente_001", "cliente_002", "cliente_003", "cliente_004"]
status_pedido = ["criado", "confirmado", "em_preparo", "enviado", "entregue"]

for i in range(1, 21):
    cliente_id = random.choice(clientes)

    pedido = {
        "pedido_id":  f"PED-{i:04d}",
        "cliente_id": cliente_id,
        "produto":    random.choice(["Notebook", "Mouse", "Monitor"]),
        "valor":      round(random.uniform(100, 5000), 2),
        "status":     random.choice(status_pedido),
        "timestamp":  time.strftime("%Y-%m-%dT%H:%M:%S"),
    }

    # Enviando com KEY = cliente_id
    # Todos os pedidos do mesmo cliente vão para a mesma partição
    # Isso garante que a ordem dos eventos por cliente seja preservada
    future = producer.send(
        topic=TOPIC,
        key=cliente_id,       # chave para particionamento
        value=pedido,
    )

    # Adiciona callbacks assíncronos
    future.add_callback(ao_enviar_com_sucesso)    # chamado se OK
    future.add_errback(ao_ter_erro)               # chamado se erro

    print(f"[ENVIADO] Pedido {pedido['pedido_id']} | Cliente: {cliente_id} | R$ {pedido['valor']}")
    time.sleep(0.3)


# ── Aguarda todos os callbacks serem processados ──────────────
# flush() bloqueia até que todas as mensagens pendentes sejam confirmadas
# Fundamental para garantir que nenhuma mensagem ficou no buffer
producer.flush()
producer.close()

print("-" * 60)
print("✅ Todos os pedidos enviados e confirmados!")

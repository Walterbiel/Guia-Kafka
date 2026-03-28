"""
consumer_simples.py
────────────────────
Consumer básico usando a biblioteca kafka-python.

O que este arquivo demonstra:
  - Como criar um KafkaConsumer
  - Como se inscrever em um topic
  - Como ler e processar mensagens
  - Como funciona o offset e o consumer group

IMPORTANTE: Rode este script ANTES de rodar o producer_simples.py
para ver as mensagens chegando em tempo real.

Uso:
  Terminal 1: python consumer_simples.py   (deixe rodando)
  Terminal 2: python producer_simples.py   (publica mensagens)
"""

import json
from kafka import KafkaConsumer


# ── Configurações ─────────────────────────────────────────────
KAFKA_BROKER   = "localhost:9092"
TOPIC          = "vendas"
CONSUMER_GROUP = "grupo-analytics"  # nome do consumer group


# ── Criação do Consumer ───────────────────────────────────────
# KafkaConsumer recebe como primeiro argumento(s) os topics a assinar
# Parâmetros importantes:
#   bootstrap_servers:    endereço do broker
#   group_id:             nome do consumer group
#   auto_offset_reset:    onde começar a ler se não houver offset salvo
#                         'earliest' = do início | 'latest' = só novas mensagens
#   enable_auto_commit:   True = o Kafka salva o offset automaticamente
#   value_deserializer:   converte bytes recebidos → Python
consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=KAFKA_BROKER,
    group_id=CONSUMER_GROUP,
    auto_offset_reset="earliest",        # começa do início do topic
    enable_auto_commit=True,             # commit automático de offset
    auto_commit_interval_ms=1000,        # faz commit a cada 1 segundo
    value_deserializer=lambda dados: json.loads(dados.decode("utf-8")),
)

print(f"✅ Consumer conectado ao Kafka em {KAFKA_BROKER}")
print(f"👂 Aguardando mensagens no topic '{TOPIC}'...")
print(f"   Consumer Group: {CONSUMER_GROUP}")
print(f"   (pressione Ctrl+C para parar)")
print("-" * 60)

total_vendas = 0
total_receita = 0.0

try:
    # O loop for itera indefinidamente sobre as mensagens que chegam
    # Cada 'mensagem' é um objeto ConsumerRecord com:
    #   .topic      → nome do topic
    #   .partition  → número da partição
    #   .offset     → offset desta mensagem
    #   .key        → chave (bytes ou None)
    #   .value      → valor já desserializado (nosso dict JSON)
    #   .timestamp  → timestamp da mensagem
    for mensagem in consumer:

        # Extrai o dado (já desserializado pelo value_deserializer)
        dado = mensagem.value

        # ── Processamento da mensagem ─────────────────────────
        # Aqui você faria o que precisa: gravar no banco, enviar email, etc.
        # Por enquanto, apenas exibimos e acumulamos estatísticas
        total_vendas += 1
        total_receita += dado.get("preco", 0) * dado.get("quantidade", 1)

        print(
            f"[RECEBIDO] "
            f"Offset: {mensagem.offset:5d} | "
            f"Partição: {mensagem.partition} | "
            f"ID: {dado.get('venda_id'):3d} | "
            f"Produto: {dado.get('produto'):10s} | "
            f"Qtd: {dado.get('quantidade')} | "
            f"R$ {dado.get('preco'):.2f}"
        )

        # Exibe subtotal a cada 5 mensagens
        if total_vendas % 5 == 0:
            print(f"\n  📊 Parcial: {total_vendas} vendas | Receita: R$ {total_receita:.2f}\n")

except KeyboardInterrupt:
    # Ctrl+C foi pressionado — encerra o consumer graciosamente
    print("\n" + "-" * 60)
    print("⛔ Consumer encerrado pelo usuário.")
    print(f"📊 Total processado: {total_vendas} vendas | Receita: R$ {total_receita:.2f}")

finally:
    # Sempre fecha o consumer, mesmo em caso de erro
    # Isso libera as partições para outros consumers do grupo
    consumer.close()
    print("✅ Consumer fechado corretamente.")

"""
consumer_avancado.py
─────────────────────
Consumer com commit manual de offset.

Por que usar commit manual?
  Com commit automático (enable_auto_commit=True), o Kafka marca
  a mensagem como "lida" ANTES de você processar.
  Se seu processamento falhar, você perde a mensagem!

  Com commit manual, você controla QUANDO o offset é confirmado:
  só depois que o processamento foi concluído com sucesso.

  Fluxo seguro:
    1. Recebe mensagem
    2. Processa (grava no banco, etc.)
    3. Confirma offset (commit) ← só aqui o Kafka sabe que foi processado
    4. Se falhar no passo 2, o Kafka vai reenviar a mensagem

Uso:
  Terminal 1: python consumer_avancado.py
  Terminal 2: python producer_avancado.py
"""

import json
import time
from kafka import KafkaConsumer, TopicPartition
from kafka.errors import CommitFailedError


# ── Configurações ─────────────────────────────────────────────
KAFKA_BROKER   = "localhost:9092"
TOPIC          = "pedidos"
CONSUMER_GROUP = "grupo-processador-pedidos"


# ── Consumer com Commit Manual ─────────────────────────────────
consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=KAFKA_BROKER,
    group_id=CONSUMER_GROUP,
    auto_offset_reset="earliest",

    # DESABILITA o commit automático
    # Agora somos responsáveis por chamar consumer.commit() manualmente
    enable_auto_commit=False,

    value_deserializer=lambda dados: json.loads(dados.decode("utf-8")),
    key_deserializer=lambda k: k.decode("utf-8") if k else None,

    # Tempo máximo sem mensagens antes de retornar do poll (ms)
    # Necessário para processar em batch
    max_poll_interval_ms=300000,   # 5 minutos
    session_timeout_ms=30000,      # 30 segundos
)

print(f"✅ Consumer com commit manual conectado")
print(f"👂 Topic: {TOPIC} | Grupo: {CONSUMER_GROUP}")
print(f"   Modo: commit manual (mais seguro)")
print("-" * 60)

# Contador para commit em batch (a cada N mensagens)
# Em vez de commitar a cada mensagem, commitamos a cada 5
# Isso melhora performance sem comprometer muito a confiabilidade
BATCH_SIZE = 5
mensagens_desde_ultimo_commit = 0
pedidos_processados = 0


def processar_pedido(pedido: dict) -> bool:
    """
    Simula o processamento de um pedido.
    Em produção, aqui ficaria: gravar no banco, enviar email, etc.

    Retorna True se processamento foi bem-sucedido, False se falhou.
    """
    try:
        # Simula processamento (0.1 segundos)
        time.sleep(0.1)

        # Simula falha ocasional (5% das vezes) para demonstrar o tratamento
        # Em produção, remova isso!
        # if random.random() < 0.05:
        #     raise Exception("Erro simulado de banco de dados")

        return True
    except Exception as e:
        print(f"  ❌ Falha ao processar pedido: {e}")
        return False


try:
    for mensagem in consumer:
        chave  = mensagem.key
        pedido = mensagem.value

        print(
            f"[RECEBENDO] "
            f"Offset: {mensagem.offset} | "
            f"Partição: {mensagem.partition} | "
            f"Cliente: {chave} | "
            f"Pedido: {pedido.get('pedido_id')}"
        )

        # ── Processamento ─────────────────────────────────────
        sucesso = processar_pedido(pedido)

        if sucesso:
            pedidos_processados += 1
            mensagens_desde_ultimo_commit += 1
            print(f"  ✅ Processado com sucesso")

            # ── Commit em Batch ───────────────────────────────
            # Commita o offset a cada BATCH_SIZE mensagens processadas
            # Isso é mais eficiente que commitar a cada mensagem
            if mensagens_desde_ultimo_commit >= BATCH_SIZE:
                try:
                    consumer.commit()  # salva o offset atual no Kafka
                    print(f"  💾 Offset commitado após {BATCH_SIZE} mensagens")
                    mensagens_desde_ultimo_commit = 0
                except CommitFailedError as e:
                    print(f"  ⚠️  Falha no commit: {e} — continuando...")

        else:
            # Se o processamento falhou, NÃO commitamos o offset
            # Na próxima execução do consumer, esta mensagem será reprocessada
            print(f"  ⚠️  Mensagem não processada — offset NÃO commitado")
            print(f"      Será reprocessada na próxima inicialização")

except KeyboardInterrupt:
    print("\n⛔ Consumer encerrado")

    # Commit final de qualquer mensagem processada mas não commitada
    if mensagens_desde_ultimo_commit > 0:
        try:
            consumer.commit()
            print(f"💾 Commit final realizado")
        except Exception as e:
            print(f"⚠️  Erro no commit final: {e}")

finally:
    consumer.close()
    print(f"✅ Total processado: {pedidos_processados} pedidos")

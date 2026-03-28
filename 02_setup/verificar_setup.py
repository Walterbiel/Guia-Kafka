"""
verificar_setup.py
──────────────────
Script para verificar se o ambiente Kafka está funcionando corretamente.

Executa uma série de testes:
  1. Conecta ao Kafka
  2. Publica uma mensagem de teste
  3. Consome a mensagem publicada
  4. Exibe o resultado

Uso:
  python verificar_setup.py
"""

import json
import time
from kafka import KafkaProducer, KafkaConsumer
from kafka.errors import NoBrokersAvailable


# ── Configurações ─────────────────────────────────────────────
KAFKA_BROKER = "localhost:9092"     # endereço do broker Kafka
TOPIC_TESTE  = "setup-verificacao"  # topic temporário para o teste


def testar_producer() -> bool:
    """
    Tenta conectar ao Kafka e publicar uma mensagem de teste.
    Retorna True se bem-sucedido, False caso contrário.
    """
    print("\n[1/3] Testando conexão com o Kafka (Producer)...")

    try:
        # Cria o producer com serialização JSON
        # value_serializer converte o dict Python → bytes UTF-8
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BROKER,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        )

        # Mensagem de teste
        mensagem = {
            "status": "ok",
            "mensagem": "Setup verificado com sucesso!",
            "timestamp": time.time(),
        }

        # Envia a mensagem e aguarda confirmação
        future = producer.send(TOPIC_TESTE, value=mensagem)
        resultado = future.get(timeout=10)  # aguarda até 10 segundos

        producer.flush()   # garante que todos os buffers foram enviados
        producer.close()   # fecha a conexão corretamente

        print(f"  ✅ Mensagem publicada na partição {resultado.partition}, offset {resultado.offset}")
        return True

    except NoBrokersAvailable:
        print("  ❌ ERRO: Kafka não encontrado em localhost:9092")
        print("     → Verifique se o Docker está rodando: docker compose up -d")
        return False
    except Exception as e:
        print(f"  ❌ ERRO inesperado: {e}")
        return False


def testar_consumer() -> bool:
    """
    Tenta consumir a mensagem publicada pelo producer de teste.
    Retorna True se bem-sucedido, False caso contrário.
    """
    print("\n[2/3] Testando leitura do Kafka (Consumer)...")

    try:
        # Cria o consumer
        # auto_offset_reset='earliest' → começa do início do topic
        # consumer_timeout_ms=5000 → para de esperar após 5 segundos sem mensagens
        consumer = KafkaConsumer(
            TOPIC_TESTE,
            bootstrap_servers=KAFKA_BROKER,
            auto_offset_reset="earliest",
            enable_auto_commit=True,
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
            consumer_timeout_ms=5000,   # timeout de 5 segundos
            group_id="grupo-verificacao-setup",
        )

        mensagens_recebidas = []

        # Itera sobre as mensagens disponíveis no topic
        for mensagem in consumer:
            mensagens_recebidas.append(mensagem.value)

        consumer.close()

        if mensagens_recebidas:
            print(f"  ✅ {len(mensagens_recebidas)} mensagem(ns) lida(s) com sucesso")
            print(f"  📨 Conteúdo: {mensagens_recebidas[-1]}")
            return True
        else:
            print("  ⚠️  Nenhuma mensagem lida (pode ser problema de timing)")
            return False

    except Exception as e:
        print(f"  ❌ ERRO ao consumir: {e}")
        return False


def exibir_resumo(producer_ok: bool, consumer_ok: bool):
    """Exibe o resumo final dos testes."""
    print("\n" + "=" * 50)
    print("[3/3] RESULTADO DO SETUP")
    print("=" * 50)

    print(f"  Producer (publicar):  {'✅ OK' if producer_ok else '❌ FALHOU'}")
    print(f"  Consumer (ler):       {'✅ OK' if consumer_ok else '❌ FALHOU'}")

    if producer_ok and consumer_ok:
        print("\n🎉 Tudo funcionando! Você pode prosseguir para o Módulo 03.")
        print("   Acesse o Kafka UI em: http://localhost:8080")
    else:
        print("\n⚠️  Algo não está certo. Verifique:")
        print("   1. docker compose up -d   (na pasta 02_setup)")
        print("   2. docker compose ps      (todos devem estar 'Up')")
        print("   3. Aguarde 30 segundos após subir o Docker")

    print("=" * 50)


if __name__ == "__main__":
    print("=" * 50)
    print("  VERIFICAÇÃO DO SETUP KAFKA")
    print("=" * 50)
    print(f"  Broker: {KAFKA_BROKER}")
    print(f"  Topic:  {TOPIC_TESTE}")

    # Executa os testes em sequência
    producer_ok = testar_producer()

    # Aguarda um pouco para a mensagem ser disponibilizada
    if producer_ok:
        time.sleep(1)

    consumer_ok = testar_consumer()

    exibir_resumo(producer_ok, consumer_ok)

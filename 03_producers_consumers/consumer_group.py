"""
consumer_group.py
──────────────────
Demonstração de Consumer Group com múltiplos workers.

O que este arquivo demonstra:
  - Como múltiplos consumers dividem a carga de um topic
  - Rebalanceamento automático de partições
  - Como simular múltiplos workers com threads

Conceito:
  Se um topic tem 4 partições e você tem 2 consumers no mesmo grupo:
    Consumer 1 → lê Partições 0 e 1
    Consumer 2 → lê Partições 2 e 3

  Se você adicionar um 3º consumer:
    Consumer 1 → lê Partição 0
    Consumer 2 → lê Partição 1
    Consumer 3 → lê Partições 2 e 3

  REBALANCEAMENTO: quando um consumer entra/sai, o Kafka redistribui
  as partições automaticamente entre os consumers restantes.

IMPORTANTE: Para testar este script corretamente, primeiro crie o
topic com múltiplas partições:

  docker exec -it kafka kafka-topics \
    --bootstrap-server localhost:9092 \
    --create --topic pedidos-multi \
    --partitions 4 \
    --replication-factor 1

Uso:
  python consumer_group.py --worker-id 1    (Terminal 1)
  python consumer_group.py --worker-id 2    (Terminal 2)
  python consumer_group.py --worker-id 3    (Terminal 3)
"""

import json
import argparse
import threading
import time
from kafka import KafkaConsumer


# ── Configurações ─────────────────────────────────────────────
KAFKA_BROKER   = "localhost:9092"
TOPIC          = "pedidos-multi"
CONSUMER_GROUP = "grupo-workers"   # TODOS usam o mesmo grupo!


def criar_consumer(worker_id: int) -> KafkaConsumer:
    """Cria e retorna um KafkaConsumer configurado."""
    return KafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        group_id=CONSUMER_GROUP,            # mesmo grupo para todos os workers
        auto_offset_reset="latest",          # só mensagens novas
        enable_auto_commit=True,
        value_deserializer=lambda d: json.loads(d.decode("utf-8")),
        # client_id identifica este consumer especificamente nos logs
        client_id=f"worker-{worker_id}",
    )


def executar_worker(worker_id: int):
    """
    Função que cada worker executa.
    Cada worker é um consumer independente do mesmo grupo.
    """
    consumer = criar_consumer(worker_id)

    print(f"[Worker {worker_id}] ✅ Iniciado | Grupo: {CONSUMER_GROUP}")
    print(f"[Worker {worker_id}] 👂 Aguardando mensagens no topic '{TOPIC}'")

    mensagens_processadas = 0

    try:
        for mensagem in consumer:
            dado = mensagem.value

            # Simula tempo de processamento variável
            time.sleep(0.1)

            mensagens_processadas += 1
            print(
                f"[Worker {worker_id}] "
                f"Partição: {mensagem.partition} | "
                f"Offset: {mensagem.offset} | "
                f"Pedido: {dado.get('pedido_id', 'N/A')}"
            )

    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()
        print(f"[Worker {worker_id}] ⛔ Encerrado | Processados: {mensagens_processadas}")


def modo_multiplos_workers(n_workers: int):
    """
    Inicia múltiplos workers em threads separadas.
    Simula um ambiente com múltiplos consumidores rodando em paralelo.
    """
    print(f"\n🚀 Iniciando {n_workers} workers no grupo '{CONSUMER_GROUP}'")
    print("   O Kafka vai distribuir as partições entre eles automaticamente")
    print("   (pressione Ctrl+C para parar todos)\n")

    threads = []

    for i in range(1, n_workers + 1):
        # Cada worker roda em uma thread separada
        thread = threading.Thread(
            target=executar_worker,
            args=(i,),
            daemon=True,  # a thread morre quando o programa principal morre
            name=f"worker-{i}",
        )
        threads.append(thread)
        thread.start()
        time.sleep(0.5)  # pequena pausa para os consumers se registrarem

    try:
        # Mantém o programa rodando enquanto as threads trabalham
        while any(t.is_alive() for t in threads):
            time.sleep(1)
    except KeyboardInterrupt:
        print("\n⛔ Encerrando todos os workers...")


# ── Ponto de entrada ──────────────────────────────────────────
if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Consumer Group Demo")
    parser.add_argument(
        "--workers",
        type=int,
        default=3,
        help="Número de workers a iniciar (padrão: 3)"
    )
    args = parser.parse_args()

    modo_multiplos_workers(args.workers)

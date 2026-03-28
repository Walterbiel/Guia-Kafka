"""
speed_layer.py — Camada de Velocidade (Arquitetura Lambda)
───────────────────────────────────────────────────────────
A Speed Layer processa os dados recentes em tempo real.
Ela complementa a Batch Layer fornecendo resultados imediatos
que a batch (por ser periódica) ainda não calculou.

O que este script faz:
  - Consome mensagens do Kafka em tempo real
  - Calcula métricas em janelas de tempo (últimos N minutos)
  - Armazena os resultados em memória (simulando Redis)
  - Mantém apenas dados "frescos" (janela deslizante)

Papel na Arquitetura Lambda:
  Kafka → [Speed Layer] → Métricas em tempo real (segundos de latência)
                        → Dados recentes disponíveis para o Serving Layer

Uso:
  python speed_layer.py
  (mantenha rodando enquanto dados chegam)
"""

import json
import time
from collections import defaultdict, deque
from datetime import datetime, timedelta
from kafka import KafkaConsumer
from threading import Thread


# ── Configurações ─────────────────────────────────────────────
KAFKA_BROKER   = "localhost:9092"
KAFKA_TOPIC    = "vendas"
CONSUMER_GROUP = "grupo-speed-layer"

# Janela de tempo: quantos minutos de dados manter na Speed Layer
JANELA_MINUTOS = 5


# ── "Banco de dados" em memória da Speed Layer ────────────────
# Em produção, isso seria o Redis ou outro store em memória
# Aqui usamos dicionários Python para simplificar
speed_store = {
    "total_vendas":    0,
    "receita_total":   0.0,
    "por_produto":     defaultdict(lambda: {"vendas": 0, "receita": 0.0}),
    "ultimas_vendas":  deque(maxlen=100),   # fila circular de últimas 100 vendas
    "ultima_atualizacao": None,
}

# Controle da janela deslizante: eventos com timestamp
janela_eventos: deque = deque()


def evento_dentro_janela(timestamp_evento: float) -> bool:
    """Verifica se um evento ainda está dentro da janela de tempo."""
    limite = time.time() - (JANELA_MINUTOS * 60)
    return timestamp_evento > limite


def expirar_eventos_antigos():
    """
    Remove da janela os eventos que já saíram do período de interesse.
    Isso mantém a Speed Layer "fresca" — só dados recentes.
    """
    while janela_eventos and not evento_dentro_janela(janela_eventos[0]["ts"]):
        evento_expirado = janela_eventos.popleft()
        # Subtrai as métricas do evento expirado
        speed_store["total_vendas"]  -= 1
        speed_store["receita_total"] -= evento_expirado["preco"] * evento_expirado["qtd"]
        prod = evento_expirado["produto"]
        speed_store["por_produto"][prod]["vendas"]  -= 1
        speed_store["por_produto"][prod]["receita"] -= evento_expirado["preco"] * evento_expirado["qtd"]


def processar_venda(dado: dict, offset: int):
    """
    Processa uma venda e atualiza as métricas da Speed Layer.
    """
    # Remove eventos fora da janela antes de processar
    expirar_eventos_antigos()

    produto    = dado.get("produto", "Desconhecido")
    preco      = float(dado.get("preco", 0))
    quantidade = int(dado.get("quantidade", 1))
    receita    = preco * quantidade

    # Atualiza contadores globais
    speed_store["total_vendas"]  += 1
    speed_store["receita_total"] += receita

    # Atualiza contadores por produto
    speed_store["por_produto"][produto]["vendas"]  += 1
    speed_store["por_produto"][produto]["receita"] += receita

    # Adiciona à fila de últimas vendas
    speed_store["ultimas_vendas"].append({
        "offset":    offset,
        "produto":   produto,
        "preco":     preco,
        "quantidade": quantidade,
        "receita":   receita,
        "timestamp": datetime.now().isoformat(),
    })

    # Adiciona ao controle da janela
    janela_eventos.append({
        "ts":      time.time(),
        "produto": produto,
        "preco":   preco,
        "qtd":     quantidade,
    })

    speed_store["ultima_atualizacao"] = datetime.now().isoformat()


def exibir_dashboard():
    """
    Exibe o dashboard da Speed Layer periodicamente.
    Simula o que o Serving Layer consultaria.
    """
    while True:
        time.sleep(5)  # atualiza a cada 5 segundos

        expirar_eventos_antigos()

        print("\n" + "═" * 55)
        print(f"  ⚡ SPEED LAYER — Últimos {JANELA_MINUTOS} minutos")
        print(f"  Atualizado: {speed_store['ultima_atualizacao'] or 'N/A'}")
        print("═" * 55)
        print(f"  Total de vendas:  {speed_store['total_vendas']:>10}")
        print(f"  Receita total:    R$ {speed_store['receita_total']:>10.2f}")
        print()
        print("  Por produto (janela atual):")
        for produto, metricas in sorted(
            speed_store["por_produto"].items(),
            key=lambda x: x[1]["receita"],
            reverse=True,
        ):
            if metricas["vendas"] > 0:
                print(f"    {produto:12s}: {metricas['vendas']:3d} vendas | "
                      f"R$ {metricas['receita']:8.2f}")
        print("═" * 55)


# ── Consumer ──────────────────────────────────────────────────
consumer = KafkaConsumer(
    KAFKA_TOPIC,
    bootstrap_servers=KAFKA_BROKER,
    group_id=CONSUMER_GROUP,
    auto_offset_reset="latest",    # speed layer: só mensagens novas
    enable_auto_commit=True,
    value_deserializer=lambda d: json.loads(d.decode("utf-8")),
)

print("=" * 55)
print("  ⚡ SPEED LAYER INICIADA")
print(f"  Janela: últimos {JANELA_MINUTOS} minutos")
print(f"  Topic: {KAFKA_TOPIC}")
print("=" * 55)

# Inicia thread do dashboard em paralelo
dashboard_thread = Thread(target=exibir_dashboard, daemon=True)
dashboard_thread.start()

try:
    for mensagem in consumer:
        dado = mensagem.value
        processar_venda(dado, mensagem.offset)
        print(f"  ← [Speed] Offset {mensagem.offset} | {dado.get('produto')} | R$ {dado.get('preco')}")

except KeyboardInterrupt:
    print("\n⛔ Speed Layer encerrada")
finally:
    consumer.close()

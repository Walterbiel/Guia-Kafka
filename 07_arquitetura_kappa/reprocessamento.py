"""
reprocessamento.py — Replay do Kafka (Arquitetura Kappa)
─────────────────────────────────────────────────────────
Este script demonstra o REPROCESSAMENTO — o superpoder da Arquitetura Kappa.

Cenário:
  Imagine que você descobriu um bug na lógica de processamento.
  Os dados dos últimos 7 dias foram calculados errado.

  Na Arquitetura Lambda: seria preciso rodar um batch job
  e aguardar horas para ter os dados corretos.

  Na Arquitetura Kappa: basta criar um NOVO consumer group
  e reler o Kafka desde o início (ou desde o ponto do erro).
  O Kafka guarda todos os eventos — é um log imutável!

Como funciona:
  1. Cria um consumer group com nome único (sem offset salvo)
  2. Configura auto_offset_reset='earliest' → começa do início
  3. Processa com a lógica CORRIGIDA
  4. Salva os resultados corrigidos

Uso:
  python reprocessamento.py [--desde-offset 0] [--nova-logica]
"""

import json
import time
import argparse
from datetime import datetime
from collections import defaultdict
from kafka import KafkaConsumer, TopicPartition
from kafka.admin import KafkaAdminClient


# ── Configurações ─────────────────────────────────────────────
KAFKA_BROKER = "localhost:9092"
KAFKA_TOPIC  = "vendas"


def logica_original(dado: dict) -> float:
    """Lógica original (com bug simulado — desconto errado)."""
    preco      = float(dado.get("preco", 0))
    quantidade = int(dado.get("quantidade", 1))
    # BUG: não estava considerando o desconto de 10% para quantidades > 3
    return preco * quantidade


def logica_corrigida(dado: dict) -> float:
    """Lógica corrigida (aplicando desconto corretamente)."""
    preco      = float(dado.get("preco", 0))
    quantidade = int(dado.get("quantidade", 1))
    receita    = preco * quantidade
    # CORREÇÃO: aplica desconto de 10% para compras de mais de 3 itens
    if quantidade > 3:
        receita = receita * 0.90
    return receita


def reprocessar(desde_inicio: bool = True, usar_logica_corrigida: bool = True):
    """
    Executa o reprocessamento completo do topic Kafka.

    Parâmetros:
        desde_inicio:            True = lê desde o offset 0
        usar_logica_corrigida:   True = usa a lógica corrigida
    """

    # Cria um consumer group com nome único para não reutilizar offsets antigos
    # Isso garante que o reprocessamento começa do zero
    grupo_reprocessamento = f"reprocessamento-{int(time.time())}"

    print("=" * 65)
    print("  🔄 REPROCESSAMENTO KAPPA (Kafka Replay)")
    print("=" * 65)
    print(f"  Consumer Group: {grupo_reprocessamento} (novo grupo!)")
    print(f"  Lógica: {'CORRIGIDA' if usar_logica_corrigida else 'ORIGINAL'}")
    print(f"  Desde: {'INÍCIO (offset 0)' if desde_inicio else 'ÚLTIMO OFFSET SALVO'}")
    print("=" * 65)

    inicio = time.time()

    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        group_id=grupo_reprocessamento,
        # 'earliest' → lê desde o início do topic
        # Como o grupo é novo, não há offset salvo, então sempre começa do início
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda d: json.loads(d.decode("utf-8")),
        # Para após 3 segundos sem novas mensagens
        # (reprocessamento termina quando chega no final do topic)
        consumer_timeout_ms=3000,
    )

    # Contadores para comparação
    resultado_original = defaultdict(float)
    resultado_corrigido = defaultdict(float)
    total_eventos = 0

    print("\n  Reprocessando eventos...")

    for mensagem in consumer:
        dado     = mensagem.value
        produto  = dado.get("produto", "N/A")

        # Calcula com ambas as lógicas para comparação
        receita_orig = logica_original(dado)
        receita_corr = logica_corrigida(dado)

        resultado_original[produto]  += receita_orig
        resultado_corrigido[produto] += receita_corr

        total_eventos += 1

        if total_eventos % 5 == 0:
            print(f"  ↺ {total_eventos} eventos reprocessados...")

    consumer.close()

    # Exibe comparação dos resultados
    duracao = time.time() - inicio

    print(f"\n  ✅ Reprocessamento concluído em {duracao:.2f}s")
    print(f"  📊 Total de eventos relidos: {total_eventos}")

    print("\n  COMPARAÇÃO — Original vs Corrigido:")
    print(f"  {'Produto':15s} | {'Original':>12s} | {'Corrigido':>12s} | {'Diferença':>12s}")
    print(f"  {'-'*15}-+-{'-'*12}-+-{'-'*12}-+-{'-'*12}")

    total_orig = 0
    total_corr = 0

    for produto in sorted(resultado_original.keys()):
        orig = resultado_original[produto]
        corr = resultado_corrigido[produto]
        diff = corr - orig
        total_orig += orig
        total_corr += corr
        sinal = "↓" if diff < 0 else "↑"
        print(
            f"  {produto:15s} | "
            f"R$ {orig:>9.2f} | "
            f"R$ {corr:>9.2f} | "
            f"{sinal} R$ {abs(diff):>8.2f}"
        )

    print(f"  {'TOTAL':15s} | R$ {total_orig:>9.2f} | R$ {total_corr:>9.2f} | "
          f"{'↓' if total_corr < total_orig else '↑'} R$ {abs(total_corr - total_orig):>8.2f}")

    print(f"\n  💡 Na Arquitetura Kappa:")
    print(f"     O resultado corrigido seria salvo no Delta Lake")
    print(f"     substituindo os dados calculados com a lógica antiga.")
    print(f"     Isso levou apenas {duracao:.1f}s — muito mais rápido que um batch job!")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Kafka Replay — Reprocessamento Kappa")
    parser.add_argument("--logica-original", action="store_true",
                        help="Usa a lógica original (com bug) em vez da corrigida")
    args = parser.parse_args()

    reprocessar(usar_logica_corrigida=not args.logica_original)

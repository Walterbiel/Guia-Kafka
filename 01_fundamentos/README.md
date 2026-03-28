# Módulo 01 — Fundamentos do Apache Kafka

> Antes de escrever qualquer linha de código, você precisa entender **o que é** Kafka e **por que ele existe**.
> Este módulo é teórico, mas é o mais importante de todos.

---

## O Problema Que o Kafka Resolve

Imagine que você tem um sistema de e-commerce. Quando um cliente faz um pedido, **várias coisas precisam acontecer ao mesmo tempo**:

1. Registrar o pedido no banco de dados
2. Enviar e-mail de confirmação
3. Notificar o estoque
4. Atualizar o dashboard de vendas
5. Gerar nota fiscal
6. Notificar o sistema logístico

Se você fizer isso de forma **síncrona** (um de cada vez), o cliente espera muito e qualquer falha quebra tudo.

Se você fizer de forma **direta entre sistemas**, cria acoplamento forte: todo sistema precisa conhecer todos os outros.

**O Kafka resolve isso com um modelo de publicação/assinatura desacoplado e em tempo real.**

```
Sem Kafka:                        Com Kafka:

Pedido → Email      ❌             Pedido → Kafka → Email
Pedido → Estoque    ❌                            → Estoque
Pedido → Fiscal     ❌                            → Fiscal
Pedido → Logística  ❌                            → Logística
(acoplado, frágil)                (desacoplado, resiliente)
```

---

## O Que é o Apache Kafka?

O Apache Kafka é uma **plataforma de streaming distribuída** criada pelo LinkedIn em 2011 e doada para a Apache Foundation.

Ele funciona como um **sistema de mensageria de alta performance** que permite:

- **Publicar** eventos (produtores)
- **Armazenar** eventos de forma durável e ordenada (brokers)
- **Consumir** eventos (consumidores)
- **Processar** eventos em tempo real

### Números para ter ideia da escala:
- LinkedIn processa **7 trilhões de mensagens por dia** com Kafka
- Kafka consegue processar **1 milhão de mensagens por segundo** em clusters bem configurados
- Netflix usa Kafka para processar **todos os eventos** de streaming em tempo real

---

## Conceitos Fundamentais

### 1. Evento (Event / Message)

Um evento é a **menor unidade de dado** no Kafka. É o "o que aconteceu".

```
Evento de exemplo:
{
  "chave": "pedido_123",
  "valor": {
    "cliente": "João Silva",
    "produto": "Notebook",
    "preco": 3500.00,
    "timestamp": "2024-01-15T10:30:00"
  }
}
```

Um evento tem:
- **Key (chave)**: opcional, usada para particionamento
- **Value (valor)**: o dado em si (geralmente JSON)
- **Timestamp**: quando o evento aconteceu
- **Headers**: metadados opcionais

---

### 2. Topic (Tópico)

Um **topic** é como uma **categoria ou canal** onde eventos são publicados.

Pense como uma pasta ou uma tabela:
- `pedidos` → todos os eventos de pedidos vão aqui
- `logs-erros` → todos os logs de erro vão aqui
- `sensores-temperatura` → leituras de sensores vão aqui

```
Topic: pedidos
─────────────────────────────────────────────────────
 [evento1] [evento2] [evento3] [evento4] [evento5] →
─────────────────────────────────────────────────────
          (mensagens adicionadas sempre no final)
```

**Características importantes:**
- Topics são **imutáveis**: eventos só são adicionados, nunca modificados
- Topics têm uma **retenção configurável** (ex: guardar eventos por 7 dias)
- Topics podem ter **múltiplas partições**

---

### 3. Partition (Partição)

Uma **partição** é como um topic é **dividido fisicamente** para escalar.

```
Topic: pedidos (3 partições)

Partição 0: [evento1] [evento4] [evento7] →
Partição 1: [evento2] [evento5] [evento8] →
Partição 2: [evento3] [evento6] [evento9] →
```

**Por que particionar?**
- **Paralelismo**: múltiplos consumers podem ler partições diferentes ao mesmo tempo
- **Escala**: você pode distribuir as partições em múltiplos brokers
- **Ordenação**: dentro de uma partição, a ordem é garantida

**Como o Kafka decide em qual partição colocar?**
- Se a mensagem tem **chave**: usa hash da chave → mesma chave sempre vai para mesma partição
- Se **não tem chave**: distribui em round-robin

---

### 4. Offset

O **offset** é o **número de sequência** de cada mensagem dentro de uma partição.

```
Partição 0:
Offset: [0]      [1]      [2]      [3]      [4]
Dados:  evento1  evento2  evento3  evento4  evento5
```

**Por que o offset é importante?**
- Cada consumer sabe **até onde leu** usando o offset
- Se um consumer cair e voltar, ele continua de onde parou
- Você pode **reler** mensagens voltando para um offset anterior

---

### 5. Broker

Um **broker** é um **servidor Kafka**.

Em produção, você tem múltiplos brokers formando um **cluster** para:
- Alta disponibilidade (se um cair, outros assumem)
- Distribuição de carga
- Replicação de dados

```
Cluster Kafka (3 brokers):

Broker 1          Broker 2          Broker 3
┌─────────┐       ┌─────────┐       ┌─────────┐
│Topic A  │       │Topic A  │       │Topic A  │
│Partição0│◄─────►│Partição1│◄─────►│Partição2│
│(líder)  │       │(líder)  │       │(líder)  │
└─────────┘       └─────────┘       └─────────┘
```

---

### 6. Producer (Produtor)

Um **produtor** é qualquer aplicação que **publica eventos** no Kafka.

```python
# Exemplo conceitual
producer.send(topic="pedidos", value={"pedido_id": 123})
```

O produtor decide:
- Em qual **topic** publicar
- Qual **chave** usar (define a partição)
- Como **serializar** a mensagem (JSON, Avro, etc.)

---

### 7. Consumer (Consumidor)

Um **consumidor** é qualquer aplicação que **lê eventos** do Kafka.

```python
# Exemplo conceitual
for mensagem in consumer.subscribe(topics=["pedidos"]):
    processar(mensagem.value)
```

O consumidor:
- Se inscreve em um ou mais topics
- Lê as mensagens **em ordem** dentro de cada partição
- Registra o **offset** de até onde leu (commit)

---

### 8. Consumer Group (Grupo de Consumidores)

Um **consumer group** é um grupo de consumers que **colaboram** para ler um topic.

```
Topic: pedidos (4 partições)

Consumer Group: "processador-pedidos"
┌──────────────────────────────────────────────┐
│  Consumer 1: lê Partição 0 e Partição 1      │
│  Consumer 2: lê Partição 2                   │
│  Consumer 3: lê Partição 3                   │
└──────────────────────────────────────────────┘
```

**Regras dos consumer groups:**
- Uma partição só pode ser lida por **um consumer** do grupo por vez
- Se um consumer cair, o Kafka **redistribui** as partições automaticamente (rebalanceamento)
- Grupos diferentes podem ler o **mesmo topic independentemente**

```
Topic: pedidos
   ├─→ Consumer Group "db-writer"     → grava no banco
   ├─→ Consumer Group "email-sender"  → envia e-mails
   └─→ Consumer Group "analytics"     → atualiza dashboard
   (cada grupo lê independentemente, do próprio offset)
```

---

### 9. Zookeeper / KRaft

Historicamente, o Kafka precisava do **Apache Zookeeper** para coordenar os brokers (eleger líderes, guardar metadados, etc.).

Desde o Kafka 3.x, existe o modo **KRaft** (Kafka Raft) que elimina a dependência do Zookeeper.

Nos exemplos deste guia, usamos **Zookeeper** por compatibilidade e facilidade de setup com Docker.

---

## Diagrama Geral do Fluxo

```
PRODUTORES                    KAFKA CLUSTER                   CONSUMIDORES

App Python  ──┐              ┌─────────────────┐   ┌──────────── Consumer Group A
App Java    ──┼─► Broker 1 ──┤    Topic        ├───┤            (grava no banco)
Sensor IoT  ──┘   Broker 2  │    "pedidos"     │   │
                  Broker 3  │   Partição 0     │   └──────────── Consumer Group B
                              │   Partição 1     │               (envia email)
                              │   Partição 2     │
                              └─────────────────┘   └──────────── Consumer Group C
                                                                  (data lake)
```

---

## Comparação com Outros Sistemas

| Característica | Kafka | RabbitMQ | Redis Pub/Sub | SQS (AWS) |
|----------------|-------|----------|---------------|-----------|
| Retenção de mensagens | Sim (configurável) | Não (consome e apaga) | Não | Não |
| Replay de mensagens | Sim | Não | Não | Não |
| Throughput | Muito alto | Médio | Alto | Médio |
| Ordenação | Por partição | Por fila | Não | Não |
| Consumer groups | Sim | Não | Não | Sim |
| Ideal para | Streaming, logs, eventos | Filas de tarefas | Cache, notificações | Filas na AWS |

---

## Quando Usar o Kafka?

**USE o Kafka quando:**
- Você precisa processar **muitos eventos por segundo**
- Múltiplos sistemas precisam consumir os **mesmos dados** independentemente
- Você precisa de **replay** (reler eventos do passado)
- Você está construindo uma **arquitetura orientada a eventos**
- Você precisa de **streaming em tempo real**

**NÃO use o Kafka quando:**
- Você tem poucas mensagens e pouca complexidade
- Você precisa de **garantia de entrega única** sem lógica adicional
- Você está em um projeto pequeno sem necessidade de escala

---

## Próximo Passo

Agora que você entende os conceitos, vá para o **Módulo 02** e suba seu ambiente Kafka local com Docker.

```bash
cd ../02_setup
cat README.md
```

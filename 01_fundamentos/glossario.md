# Glossário Apache Kafka

Referência rápida de todos os termos usados neste guia.

| Termo | Definição |
|-------|-----------|
| **Broker** | Servidor Kafka. Um cluster tem múltiplos brokers. |
| **Topic** | Canal/categoria onde mensagens são publicadas. |
| **Partition** | Divisão física de um topic para paralelismo. |
| **Offset** | Número sequencial de cada mensagem em uma partição. |
| **Producer** | Aplicação que publica mensagens no Kafka. |
| **Consumer** | Aplicação que lê mensagens do Kafka. |
| **Consumer Group** | Grupo de consumers que dividem a leitura de um topic. |
| **Rebalancing** | Redistribuição de partições quando consumers entram/saem. |
| **Commit** | Ato de salvar o offset lido para não processar de novo. |
| **Retention** | Quanto tempo o Kafka guarda as mensagens (ex: 7 dias). |
| **Replication Factor** | Quantas cópias de cada partição existem nos brokers. |
| **Leader** | Broker responsável por uma partição (leitura/escrita). |
| **Replica** | Cópia de uma partição em outro broker (failover). |
| **ISR** | In-Sync Replicas — réplicas atualizadas com o líder. |
| **Lag** | Quantas mensagens o consumer ainda não leu. |
| **At-least-once** | Garantia: mensagem entregue pelo menos uma vez (pode duplicar). |
| **At-most-once** | Garantia: mensagem entregue no máximo uma vez (pode perder). |
| **Exactly-once** | Garantia: mensagem entregue exatamente uma vez (sem perda/duplicata). |
| **Serializer** | Converte objeto Python → bytes para enviar ao Kafka. |
| **Deserializer** | Converte bytes recebidos do Kafka → objeto Python. |
| **Schema Registry** | Serviço que gerencia schemas (Avro, Protobuf, JSON Schema). |
| **Kafka Connect** | Framework para conectar Kafka a fontes/destinos externos. |
| **Kafka Streams** | Biblioteca Java para processamento de streams no Kafka. |
| **KSQL / ksqlDB** | SQL para processar streams Kafka em tempo real. |
| **Zookeeper** | Serviço de coordenação usado historicamente pelo Kafka. |
| **KRaft** | Modo novo do Kafka sem dependência do Zookeeper (Kafka 3.x+). |
| **Idempotent Producer** | Produtor que evita duplicatas mesmo com retries. |
| **Transactional Producer** | Produtor que garante atomicidade em múltiplos topics. |
| **Dead Letter Queue** | Topic para onde vão mensagens que falharam no processamento. |
| **Throughput** | Quantidade de dados processados por unidade de tempo. |
| **Latência** | Tempo entre publicar e consumir uma mensagem. |

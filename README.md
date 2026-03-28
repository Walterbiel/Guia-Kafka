# Apache Kafka & Pipelines em Real-Time

> Guia completo de estudo sobre Apache Kafka: do zero absoluto até pipelines em produção com bancos de dados, data lakes, arquitetura Lambda e Kappa.

---

## Sumário

- [Visão Geral](#visão-geral)
- [Para Quem é Este Guia](#para-quem-é-este-guia)
- [O Que Você Vai Aprender](#o-que-você-vai-aprender)
- [Arquitetura do Repositório](#arquitetura-do-repositório)
- [Estrutura de Pastas](#estrutura-de-pastas)
- [Tecnologias Utilizadas](#tecnologias-utilizadas)
- [Pré-requisitos](#pré-requisitos)
- [Como Instalar](#como-instalar)
- [Como Executar](#como-executar)
- [Módulos do Guia](#módulos-do-guia)
- [Projetos Práticos](#projetos-práticos)
- [Arquiteturas Cobertas](#arquiteturas-cobertas)
- [Boas Práticas Aplicadas](#boas-práticas-aplicadas)
- [Possíveis Melhorias](#possíveis-melhorias)
- [Autor](#autor)

---

## Visão Geral

Este repositório é um **guia de estudo completo e prático** sobre Apache Kafka aplicado a pipelines de dados em tempo real.

O Apache Kafka é uma das ferramentas mais importantes da engenharia de dados moderna. Ele é usado por empresas como Netflix, Uber, LinkedIn e Nubank para processar **bilhões de eventos por dia** de forma confiável, escalável e em tempo real.

Este guia foi criado para levar você do **zero absoluto** — sem nenhum conhecimento prévio — até a construção de **pipelines reais** que integram Kafka com:

- Bancos de dados relacionais (PostgreSQL e SQL Server)
- Data Lakes modernos (Delta Lake + MinIO)
- Arquitetura Lambda (batch + streaming)
- Arquitetura Kappa (streaming puro)

---

## Para Quem é Este Guia

| Perfil | Benefício |
|--------|-----------|
| Iniciante em dados | Aprende Kafka do zero com linguagem acessível |
| Analista de dados | Entende como dados chegam em tempo real |
| Engenheiro de dados júnior | Constrói pipelines reais prontos para portfólio |
| Desenvolvedor Python | Aprende a integrar Kafka com Python e bancos |
| Estudante | Material completo, didático e gratuito |

**Não é necessário nenhum conhecimento prévio de Kafka.**
Conhecimento básico de Python e Docker é recomendado.

---

## O Que Você Vai Aprender

```
✅ O que é Kafka e por que ele existe
✅ Conceitos fundamentais: broker, topic, partition, offset, consumer group
✅ Subir um ambiente Kafka completo com Docker Compose
✅ Criar produtores e consumidores em Python
✅ Enviar e consumir mensagens com kafka-python e confluent-kafka
✅ Construir pipelines que gravam no PostgreSQL em tempo real
✅ Construir pipelines que gravam no SQL Server em tempo real
✅ Construir pipelines que gravam em Data Lakes (Delta Lake + MinIO)
✅ Entender e implementar Arquitetura Lambda
✅ Entender e implementar Arquitetura Kappa
✅ Projetos práticos completos com casos reais
```

---

## Arquitetura do Repositório

```
Produtor (Python)
     │
     ▼
┌─────────────────────────────────────┐
│           Apache Kafka              │
│  ┌────────┐  ┌────────┐  ┌───────┐  │
│  │ Topic  │  │ Topic  │  │ Topic │  │
│  │pedidos │  │  logs  │  │  iot  │  │
│  └────────┘  └────────┘  └───────┘  │
└─────────────────────────────────────┘
     │              │            │
     ▼              ▼            ▼
┌─────────┐  ┌──────────┐  ┌──────────┐
│PostgreSQL│  │ MinIO /  │  │  Delta   │
│SQL Server│  │    S3    │  │  Lake    │
└─────────┘  └──────────┘  └──────────┘

Arquitetura Lambda:               Arquitetura Kappa:
  Kafka → Speed Layer (real-time)   Kafka → Stream Processing (tudo)
  Kafka → Batch Layer (histórico)   Kafka → Reprocessamento por replay
  Serving Layer (consultas)
```

---

## Estrutura de Pastas

```
kafka-realtime-pipelines/
│
├── README.md                          # Este arquivo
├── .gitignore                         # Arquivos ignorados pelo git
├── requirements.txt                   # Dependências Python
├── .env.example                       # Variáveis de ambiente exemplo
│
├── 01_fundamentos/                    # Teoria e conceitos base
│   ├── README.md                      # Explicação detalhada dos conceitos
│   ├── conceitos.md                   # Broker, topic, partition, offset...
│   └── glossario.md                   # Glossário completo do Kafka
│
├── 02_setup/                          # Configuração do ambiente
│   ├── README.md                      # Como subir o ambiente
│   ├── docker-compose.yml             # Kafka + Zookeeper + UI
│   └── verificar_setup.py             # Script para testar conexão
│
├── 03_producers_consumers/            # Produtores e consumidores
│   ├── README.md                      # Explicação com diagramas
│   ├── producer_simples.py            # Produtor básico com kafka-python
│   ├── consumer_simples.py            # Consumidor básico com kafka-python
│   ├── producer_avancado.py           # Produtor com serialização e configs
│   ├── consumer_avancado.py           # Consumidor com commit manual
│   └── consumer_group.py             # Consumer group com múltiplos workers
│
├── 04_pipelines_bancos/               # Kafka → Bancos de dados
│   ├── README.md                      # Arquitetura e fluxo
│   ├── pipeline_postgresql.py         # Kafka → PostgreSQL em real-time
│   ├── pipeline_sqlserver.py          # Kafka → SQL Server em real-time
│   └── schemas/
│       └── create_tables.sql          # DDL das tabelas utilizadas
│
├── 05_data_lake/                      # Kafka → Data Lake
│   ├── README.md                      # Conceito de data lake em streaming
│   ├── docker-compose-minio.yml       # MinIO para simular S3 local
│   ├── pipeline_minio.py              # Kafka → MinIO (Parquet)
│   └── pipeline_delta_lake.py        # Kafka → Delta Lake
│
├── 06_arquitetura_lambda/             # Arquitetura Lambda
│   ├── README.md                      # Teoria + diagrama + implementação
│   ├── speed_layer.py                 # Camada de velocidade (real-time)
│   ├── batch_layer.py                 # Camada batch (histórico)
│   └── serving_layer.py              # Camada de serviço (queries)
│
├── 07_arquitetura_kappa/              # Arquitetura Kappa
│   ├── README.md                      # Teoria + diagrama + implementação
│   ├── kappa_pipeline.py             # Pipeline Kappa completo
│   └── reprocessamento.py            # Como fazer replay de eventos
│
└── 08_projetos_praticos/              # Projetos completos
    ├── projeto_01_ecommerce/          # Pedidos de e-commerce em real-time
    │   ├── README.md
    │   ├── producer_pedidos.py
    │   ├── consumer_pedidos_db.py
    │   └── consumer_pedidos_lake.py
    ├── projeto_02_logs_realtime/      # Processamento de logs em real-time
    │   ├── README.md
    │   ├── producer_logs.py
    │   └── consumer_logs_alertas.py
    └── projeto_03_iot_sensores/       # Dados de sensores IoT
        ├── README.md
        ├── producer_sensores.py
        └── consumer_sensores_delta.py
```

---

## Tecnologias Utilizadas

| Tecnologia | Versão | Função |
|------------|--------|--------|
| Apache Kafka | 3.5+ | Message broker principal |
| Apache Zookeeper | 3.7+ | Coordenação do cluster Kafka |
| Python | 3.10+ | Linguagem principal |
| kafka-python | 2.0+ | Client Kafka para Python |
| confluent-kafka | 2.3+ | Client Kafka alternativo (mais robusto) |
| Docker + Docker Compose | latest | Ambiente local isolado |
| PostgreSQL | 15+ | Banco de dados relacional |
| SQL Server | 2022 | Banco de dados relacional Microsoft |
| MinIO | latest | Storage S3-compatível local |
| Delta Lake (deltalake) | 0.14+ | Formato de tabela para data lake |
| pandas | 2.0+ | Transformações de dados |
| pyarrow | 13+ | Serialização Parquet/Arrow |
| Kafka UI | latest | Interface web para monitorar Kafka |

---

## Pré-requisitos

Antes de começar, você precisa ter instalado:

```bash
# Verificar Docker
docker --version
# Docker version 24.x ou superior

# Verificar Docker Compose
docker compose version
# Docker Compose version 2.x ou superior

# Verificar Python
python --version
# Python 3.10 ou superior

# Verificar pip
pip --version
```

Se não tiver o Docker instalado:
- Windows/Mac: https://www.docker.com/products/docker-desktop
- Linux: `sudo apt install docker.io docker-compose-v2`

---

## Como Instalar

### 1. Clone o repositório

```bash
git clone https://github.com/Walterbiel/kafka-realtime-pipelines.git
cd kafka-realtime-pipelines
```

### 2. Crie um ambiente virtual Python

```bash
# Criar ambiente virtual
python -m venv venv

# Ativar no Windows
venv\Scripts\activate

# Ativar no Linux/Mac
source venv/bin/activate
```

### 3. Instale as dependências Python

```bash
pip install -r requirements.txt
```

### 4. Configure as variáveis de ambiente

```bash
# Copie o arquivo de exemplo
cp .env.example .env

# Edite com seus valores (use seu editor favorito)
notepad .env        # Windows
nano .env           # Linux/Mac
```

### 5. Suba o ambiente Kafka com Docker

```bash
cd 02_setup
docker compose up -d
```

### 6. Verifique se está funcionando

```bash
python 02_setup/verificar_setup.py
```

---

## Como Executar

Cada módulo tem seu próprio README com instruções específicas.
A sequência recomendada de estudo é:

```bash
# Módulo 1: Leia os fundamentos (não tem código para rodar)
# Acesse: 01_fundamentos/README.md

# Módulo 2: Suba o ambiente
cd 02_setup
docker compose up -d
python verificar_setup.py

# Módulo 3: Primeiro produtor e consumidor
# Terminal 1 (consumidor primeiro):
python 03_producers_consumers/consumer_simples.py

# Terminal 2 (produtor):
python 03_producers_consumers/producer_simples.py

# Módulo 4: Pipeline para banco de dados
python 04_pipelines_bancos/pipeline_postgresql.py

# Módulo 5: Pipeline para data lake
python 05_data_lake/pipeline_minio.py

# Módulo 6: Arquitetura Lambda
python 06_arquitetura_lambda/speed_layer.py   # Terminal 1
python 06_arquitetura_lambda/batch_layer.py   # Terminal 2

# Módulo 7: Arquitetura Kappa
python 07_arquitetura_kappa/kappa_pipeline.py

# Projetos práticos (ver README de cada um)
```

---

## Módulos do Guia

| # | Módulo | Conteúdo |
|---|--------|----------|
| 01 | Fundamentos | O que é Kafka, por que existe, conceitos-chave |
| 02 | Setup | Docker Compose com Kafka + UI de monitoramento |
| 03 | Producers & Consumers | Envio e leitura de mensagens em Python |
| 04 | Pipelines para Bancos | Gravar dados em PostgreSQL e SQL Server |
| 05 | Data Lake | Gravar dados em MinIO e Delta Lake |
| 06 | Arq. Lambda | Batch + Speed + Serving layers |
| 07 | Arq. Kappa | Streaming puro com reprocessamento |
| 08 | Projetos Práticos | E-commerce, logs, IoT — casos reais |

---

## Projetos Práticos

### Projeto 1 — E-commerce em Real-Time
Simula um sistema de pedidos online onde cada pedido é publicado no Kafka e processado simultaneamente por dois consumers: um que grava no banco de dados e outro que grava no data lake.

### Projeto 2 — Processamento de Logs
Simula uma aplicação gerando logs de erro, warning e info. O consumer filtra logs críticos e dispara alertas em tempo real.

### Projeto 3 — Sensores IoT
Simula sensores de temperatura e umidade enviando leituras a cada segundo. O consumer detecta anomalias e grava os dados no Delta Lake para análise histórica.

---

## Arquiteturas Cobertas

### Arquitetura Lambda
```
Dados → Kafka
           ├─→ Speed Layer  (Kafka Consumer → Redis/PostgreSQL) → Serving
           └─→ Batch Layer  (Kafka → Parquet/Delta Lake)        → Serving
                                                                      ↓
                                                              Consulta unificada
```
**Quando usar:** Quando você precisa de respostas em tempo real E análise histórica completa.

### Arquitetura Kappa
```
Dados → Kafka (log imutável e duradouro)
           └─→ Stream Processing (sempre streaming)
                     ├─→ Resultado atual
                     └─→ Reprocessamento (replay do início)
```
**Quando usar:** Quando o streaming cobre todos os casos de uso e você quer arquitetura simples.

---

## Boas Práticas Aplicadas

- **Separação por módulos**: cada conceito tem sua própria pasta isolada
- **Código comentado**: todo arquivo tem comentários explicando cada bloco
- **Docker para ambiente**: nenhuma instalação manual do Kafka necessária
- **Variáveis de ambiente**: nenhuma credencial hardcoded no código
- **Consumer groups**: demonstração correta de escalabilidade
- **Commit manual de offsets**: controle explícito para evitar perda de dados
- **Tratamento de erros**: todos os pipelines têm try/except adequado
- **Serialização JSON**: formato universal e legível para as mensagens

---

## Possíveis Melhorias

- [ ] Adicionar Schema Registry com Avro
- [ ] Adicionar Kafka Streams para processamento nativo
- [ ] Adicionar Apache Flink para streaming avançado
- [ ] Adicionar monitoramento com Prometheus + Grafana
- [ ] Adicionar testes automatizados com pytest
- [ ] Adicionar exemplos com Kafka Connect
- [ ] Adicionar CDC (Change Data Capture) com Debezium
- [ ] Pipeline com Spark Structured Streaming

---

## Autor

**Walter Gonzaga**

| Canal | Link |
|-------|------|
| YouTube | [@gonzagadosdados](https://www.youtube.com/@gonzagadosdados) |
| Instagram | [@walter.codadados](https://www.instagram.com/walter.codadados) |
| LinkedIn | [walter-gonzaga](https://www.linkedin.com/in/walter-gonzaga) |
| GitHub | [Walterbiel](https://github.com/Walterbiel) |

---

> Se este repositório te ajudou, deixa uma ⭐ no GitHub!
> Dúvidas? Abre uma issue ou me chama nas redes sociais.

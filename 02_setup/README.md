# Módulo 02 — Setup do Ambiente com Docker

> Vamos subir um ambiente Kafka completo localmente usando Docker Compose.
> Você terá Kafka, Zookeeper, uma interface web visual e PostgreSQL prontos para uso.

---

## O Que Vamos Subir

| Serviço | Porta | Acesso |
|---------|-------|--------|
| Zookeeper | 2181 | interno (não acessar diretamente) |
| Kafka Broker | 9092 | `localhost:9092` (seu Python conecta aqui) |
| Kafka UI | 8080 | http://localhost:8080 (interface web) |
| PostgreSQL | 5432 | `localhost:5432` |

---

## Passo a Passo

### 1. Suba os containers

```bash
# Na pasta 02_setup
docker compose up -d
```

O `-d` significa "detached" — roda em background.

**Primeira vez:** vai baixar as imagens (~1-2 GB). Aguarde.

### 2. Verifique se está tudo rodando

```bash
docker compose ps
```

Todos os serviços devem aparecer como `Up` ou `healthy`.

### 3. Acesse a interface web do Kafka

Abra no navegador: **http://localhost:8080**

Você verá o painel do Kafka UI com:
- Brokers disponíveis
- Topics criados
- Consumer groups

### 4. Teste a conexão via Python

```bash
cd ..  # volte para a raiz do projeto
python 02_setup/verificar_setup.py
```

---

## Comandos Úteis

```bash
# Ver logs do Kafka em tempo real
docker compose logs -f kafka

# Parar tudo (mantém dados)
docker compose stop

# Parar e remover containers (mantém volumes)
docker compose down

# Parar, remover containers E volumes (apaga tudo)
docker compose down -v

# Reiniciar apenas o Kafka
docker compose restart kafka

# Entrar no container do Kafka
docker exec -it kafka bash
```

---

## Criar Topics Manualmente (Opcional)

Os topics são criados automaticamente quando você publica mensagens.
Mas você também pode criar manualmente:

```bash
# Criar topic com 3 partições e replication factor 1
docker exec -it kafka kafka-topics \
  --bootstrap-server localhost:9092 \
  --create \
  --topic meu-topic \
  --partitions 3 \
  --replication-factor 1

# Listar topics
docker exec -it kafka kafka-topics \
  --bootstrap-server localhost:9092 \
  --list

# Detalhes de um topic
docker exec -it kafka kafka-topics \
  --bootstrap-server localhost:9092 \
  --describe \
  --topic meu-topic
```

---

## Testar com Producer/Consumer de Linha de Comando

```bash
# Terminal 1 — Consumer (lê mensagens)
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic teste \
  --from-beginning

# Terminal 2 — Producer (envia mensagens)
docker exec -it kafka kafka-console-producer \
  --bootstrap-server localhost:9092 \
  --topic teste
# (digita mensagens e pressiona Enter para enviar)
```

---

## Solução de Problemas

**Erro: `Connection refused localhost:9092`**
→ Aguarde 30 segundos após o `docker compose up`. O Kafka demora para inicializar.

**Erro: `Zookeeper not available`**
→ O Kafka depende do Zookeeper. Verifique: `docker compose logs zookeeper`

**Porta 8080 em uso**
→ Troque no docker-compose.yml: `"8081:8080"` e acesse http://localhost:8081

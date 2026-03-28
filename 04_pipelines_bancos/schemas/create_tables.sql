-- ─────────────────────────────────────────────────────────────
-- create_tables.sql
-- DDL para criar as tabelas usadas nos pipelines de bancos de dados
--
-- Executar no PostgreSQL:
--   psql -h localhost -U postgres -d kafka_demo -f create_tables.sql
-- ─────────────────────────────────────────────────────────────

-- ── PostgreSQL ─────────────────────────────────────────────────

-- Tabela de vendas recebidas em tempo real via Kafka
CREATE TABLE IF NOT EXISTS vendas_realtime (
    id          SERIAL PRIMARY KEY,
    venda_id    INTEGER NOT NULL,
    produto     VARCHAR(100) NOT NULL,
    quantidade  INTEGER NOT NULL,
    preco       NUMERIC(10, 2) NOT NULL,
    receita     NUMERIC(12, 2) GENERATED ALWAYS AS (quantidade * preco) STORED,
    kafka_offset    BIGINT,         -- offset da mensagem no Kafka (rastreabilidade)
    kafka_partition INTEGER,        -- partição onde a mensagem estava
    processado_em   TIMESTAMP DEFAULT NOW(),
    event_timestamp VARCHAR(30)     -- timestamp original do evento
);

-- Índice para buscas por produto
CREATE INDEX IF NOT EXISTS idx_vendas_produto ON vendas_realtime(produto);

-- Índice para buscas por data de processamento
CREATE INDEX IF NOT EXISTS idx_vendas_processado_em ON vendas_realtime(processado_em);

-- ─────────────────────────────────────────────────────────────

-- Tabela de pedidos recebidos em tempo real via Kafka
CREATE TABLE IF NOT EXISTS pedidos_realtime (
    id              SERIAL PRIMARY KEY,
    pedido_id       VARCHAR(20) UNIQUE NOT NULL,
    cliente_id      VARCHAR(20) NOT NULL,
    produto         VARCHAR(100) NOT NULL,
    valor           NUMERIC(10, 2) NOT NULL,
    status          VARCHAR(20) NOT NULL,
    kafka_offset    BIGINT,
    kafka_partition INTEGER,
    processado_em   TIMESTAMP DEFAULT NOW(),
    event_timestamp VARCHAR(30)
);

CREATE INDEX IF NOT EXISTS idx_pedidos_cliente ON pedidos_realtime(cliente_id);
CREATE INDEX IF NOT EXISTS idx_pedidos_status ON pedidos_realtime(status);

-- ─────────────────────────────────────────────────────────────

-- Tabela de controle de offsets (para commit manual gerenciado pela aplicação)
-- Útil quando você quer controle total sobre o offset fora do Kafka
CREATE TABLE IF NOT EXISTS kafka_offsets_control (
    topic       VARCHAR(100) NOT NULL,
    partition_n INTEGER NOT NULL,
    last_offset BIGINT NOT NULL,
    updated_at  TIMESTAMP DEFAULT NOW(),
    PRIMARY KEY (topic, partition_n)
);

-- ─────────────────────────────────────────────────────────────
-- Para SQL Server, use os equivalentes abaixo:
-- ─────────────────────────────────────────────────────────────

-- CREATE TABLE vendas_realtime (
--     id              INT IDENTITY(1,1) PRIMARY KEY,
--     venda_id        INT NOT NULL,
--     produto         NVARCHAR(100) NOT NULL,
--     quantidade      INT NOT NULL,
--     preco           DECIMAL(10, 2) NOT NULL,
--     kafka_offset    BIGINT,
--     kafka_partition INT,
--     processado_em   DATETIME2 DEFAULT GETDATE(),
--     event_timestamp NVARCHAR(30)
-- );

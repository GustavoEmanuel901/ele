-- Conectar ao banco alvo
\c target_db;

-- Criar tabela signal
CREATE TABLE IF NOT EXISTS signal (
    id SERIAL PRIMARY KEY,
    name VARCHAR(50) NOT NULL UNIQUE
);

-- Criar tabela data
CREATE TABLE IF NOT EXISTS data (
    id SERIAL PRIMARY KEY,
    timestamp TIMESTAMP NOT NULL,
    signal_id INTEGER NOT NULL REFERENCES signal(id),
    value FLOAT NOT NULL
);

-- Criar índices
CREATE INDEX IF NOT EXISTS idx_data_timestamp ON data(timestamp);
CREATE INDEX IF NOT EXISTS idx_data_signal_id ON data(signal_id);

-- Inserir sinais padrão
INSERT INTO signal (name) VALUES ('wind_speed'), ('power')
ON CONFLICT (name) DO NOTHING;

-- Verificar estrutura
SELECT * FROM signal;
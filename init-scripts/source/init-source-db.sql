-- init-source-db-fixed.sql
-- Criar tabela data (se não existir)
CREATE TABLE IF NOT EXISTS data (
    id SERIAL PRIMARY KEY,
    timestamp TIMESTAMP NOT NULL,
    wind_speed FLOAT,
    power FLOAT,
    ambient_temperature FLOAT
);

-- Criar índice (se não existir)
CREATE INDEX IF NOT EXISTS idx_data_timestamp ON data(timestamp);

-- Inserir dados usando generate_series (MUITO MAIS SIMPLES E SEM ERROS)
INSERT INTO data (timestamp, wind_speed, power, ambient_temperature)
SELECT 
    generate_series(
        '2024-01-01 00:00:00'::timestamp,
        '2024-01-10 23:59:00'::timestamp,
        '1 minute'::interval
    ) as timestamp,
    5 + (random() * 15) as wind_speed,
    100 + (random() * 900) as power,
    15 + (random() * 20) as ambient_temperature;

-- Mostrar resultado
SELECT 
    'Script executado com sucesso!' as status,
    MIN(timestamp) as data_inicio,
    MAX(timestamp) as data_fim,
    COUNT(*) as total_registros
FROM data;
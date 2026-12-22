CREATE TABLE bronze_leituras (
  cidade text, hash text, payload jsonb NOT NULL, coletado_em timestamptz DEFAULT now(),
  PRIMARY KEY (cidade, hash));
CREATE TABLE silver_medicoes (
  cidade text, medido_em timestamp, pm2_5 real, pm10 real,
  PRIMARY KEY (cidade, medido_em));
CREATE TABLE gold_diario (
  cidade text, dia date, media_pm2_5 real, media_pm10 real, horas int, alerta boolean,
  PRIMARY KEY (cidade, dia));

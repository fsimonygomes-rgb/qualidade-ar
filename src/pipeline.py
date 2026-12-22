"""Pipeline de qualidade do ar: API -> Bronze -> Silver -> Gold."""
import hashlib
import json
import os
from datetime import datetime, timedelta, timezone

import psycopg
import requests
from prefect import flow, get_run_logger, task
from prefect.runtime import task_run

API = "https://air-quality-api.open-meteo.com/v1/air-quality"
CIDADES = {
    "Sao Paulo": (-23.55, -46.63),
    "Rio de Janeiro": (-22.91, -43.17),
    "Curitiba": (-25.43, -49.27),
    "Florianopolis": (-27.59, -48.55),
}
# Diretrizes da OMS (2021) para média de 24 h, em µg/m³
LIMITE_PM2_5, LIMITE_PM10 = 15, 45
MINIMO_HORAS = 18  # evita alerta com o dia pouco preenchido


def conectar():
    return psycopg.connect(os.environ["DATABASE_URL"])


def agora_local():
    """Horário de Brasília (UTC-3), sem fuso, igual ao retornado pela API."""
    return datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(hours=3)


@task(retries=3, retry_delay_seconds=[5, 15, 30])
def extrair(cidade: str) -> dict:
    if os.getenv("SIMULAR_FALHA") == "1" and task_run.run_count == 1:
        raise ConnectionError("Falha simulada na primeira tentativa")
    lat, lon = CIDADES[cidade]
    resposta = requests.get(API, timeout=20, params={
        "latitude": lat, "longitude": lon, "hourly": "pm2_5,pm10",
        "past_days": 2, "forecast_days": 1, "timezone": "America/Sao_Paulo"})
    resposta.raise_for_status()
    return resposta.json()


@task(retries=2, retry_delay_seconds=5)
def carregar_bronze(cidade: str, payload: dict):
    horas = json.dumps(payload["hourly"], sort_keys=True)
    with conectar() as con:
        con.execute(
            """INSERT INTO bronze_leituras (cidade, hash, payload) VALUES (%s, %s, %s)
               ON CONFLICT (cidade, hash) DO UPDATE SET coletado_em = now()""",
            (cidade, hashlib.sha256(horas.encode()).hexdigest(), json.dumps(payload)))


def limpar(payload: dict, ate: datetime) -> list[tuple]:
    """Descarta previsões futuras, valores nulos e negativos."""
    h = payload["hourly"]
    linhas = []
    for t, p25, p10 in zip(h["time"], h["pm2_5"], h["pm10"]):
        momento = datetime.fromisoformat(t)
        if momento <= ate and p25 is not None and p10 is not None and min(p25, p10) >= 0:
            linhas.append((momento, p25, p10))
    return linhas


@task
def transformar_silver(cidade: str) -> int:
    with conectar() as con:
        payload = con.execute(
            "SELECT payload FROM bronze_leituras WHERE cidade = %s "
            "ORDER BY coletado_em DESC LIMIT 1", (cidade,)).fetchone()[0]
        linhas = limpar(payload, agora_local())
        con.cursor().executemany(
            """INSERT INTO silver_medicoes VALUES (%s, %s, %s, %s)
               ON CONFLICT (cidade, medido_em)
               DO UPDATE SET pm2_5 = EXCLUDED.pm2_5, pm10 = EXCLUDED.pm10""",
            [(cidade, *linha) for linha in linhas])
    return len(linhas)


@task
def agregar_gold():
    with conectar() as con:
        con.execute(
            """INSERT INTO gold_diario
               SELECT cidade, medido_em::date, avg(pm2_5), avg(pm10), count(*),
                      count(*) >= %s AND (avg(pm2_5) > %s OR avg(pm10) > %s)
               FROM silver_medicoes GROUP BY 1, 2
               ON CONFLICT (cidade, dia) DO UPDATE SET
                 media_pm2_5 = EXCLUDED.media_pm2_5, media_pm10 = EXCLUDED.media_pm10,
                 horas = EXCLUDED.horas, alerta = EXCLUDED.alerta""",
            (MINIMO_HORAS, LIMITE_PM2_5, LIMITE_PM10))
        alertas = con.execute(
            "SELECT cidade, dia, media_pm2_5, media_pm10 FROM gold_diario "
            "WHERE alerta ORDER BY dia DESC LIMIT 10").fetchall()
    log = get_run_logger()
    for cidade, dia, p25, p10 in alertas:
        log.warning("ALERTA %s %s: PM2.5=%.1f PM10=%.1f", cidade, dia, p25, p10)


def avisar_falha(flow, flow_run, state):
    print(f"FALHA no flow {flow_run.name}: {state.message}")


@flow(log_prints=True, on_failure=[avisar_falha])
def qualidade_do_ar():
    falhas = []
    for cidade in CIDADES:
        try:  # a falha de uma cidade não impede as demais
            carregar_bronze(cidade, extrair(cidade))
            print(f"{cidade}: {transformar_silver(cidade)} medições")
        except Exception as erro:
            falhas.append(f"{cidade}: {erro}")
    agregar_gold()
    if falhas:
        raise RuntimeError("; ".join(falhas))


if __name__ == "__main__":
    qualidade_do_ar(return_state=True)  # primeira carga ao subir
    qualidade_do_ar.serve(name="a-cada-hora", cron="5 * * * *")

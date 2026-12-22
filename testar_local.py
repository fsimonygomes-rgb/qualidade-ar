"""Roda o flow duas vezes com API simulada e confere que nada duplica.
Requer DATABASE_URL apontando para um banco com sql/schema.sql aplicado."""
import sys
from datetime import timedelta
from unittest.mock import patch

sys.path.insert(0, "src")
import pipeline as p

inicio = p.agora_local().replace(minute=0, second=0, microsecond=0) - timedelta(hours=47)
horas = [(inicio + timedelta(hours=i)).isoformat() for i in range(60)]


class Resposta:
    def raise_for_status(self): pass
    def json(self):
        return {"hourly": {"time": horas, "pm2_5": [20.0] * 60, "pm10": [30.0] * 60}}


def contar():
    with p.conectar() as c:
        return [c.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
                for t in ("bronze_leituras", "silver_medicoes", "gold_diario")]


with patch.object(p.requests, "get", return_value=Resposta()):
    p.qualidade_do_ar()
    primeira = contar()
    p.qualidade_do_ar()
    assert contar() == primeira, "houve duplicação"
print("OK", primeira)

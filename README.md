# Monitor de qualidade do ar

## Problema
Poluição por material particulado afeta a saúde, e os dados brutos horários são difíceis de acompanhar.
O pipeline coleta PM2.5 e PM10 de quatro capitais, calcula médias diárias e sinaliza dias acima
das diretrizes da OMS (2021): PM2.5 > 15 µg/m³ ou PM10 > 45 µg/m³ em 24 h.
Os dados vêm da API Open-Meteo Air Quality e são estimativas de modelo atmosférico, não de estações.

## Arquitetura
```mermaid
flowchart LR
  A[Open-Meteo] --> B[(Bronze: JSON bruto)] --> C[(Silver: medições limpas)] --> D[(Gold: médias e alertas)]
  P[Prefect: cron, retries, UI] -. orquestra .-> B & C & D
```

## Ferramentas e decisões
- **Prefect, não Airflow:** um flow simples em Python, agendado com `serve()`, dispensa scheduler, webserver e workers separados.
- **PostgreSQL:** chaves primárias e `ON CONFLICT` resolvem a idempotência no próprio banco.
- **Medalhão:** guardar o bruto permite reprocessar a Silver sem chamar a API de novo.
- **Idempotência:** Bronze usa (cidade, hash do conteúdo), Silver (cidade, hora) e Gold (cidade, dia).
- **Resiliência:** 3 novas tentativas na API com espera crescente, falha isolada por cidade e callback `on_failure`.
- **Alertas:** só com pelo menos 18 horas de dados no dia. Horas futuras (previsão) são descartadas.
- **Limitação:** os alertas são registrados no log e na tabela Gold; não há envio por e-mail.

## Como executar
Requer Docker com Compose e internet.
```bash
docker compose up --build
```
- Interface do Prefect: http://localhost:4200 (agendamento a cada hora, no minuto 5).
- Consultar resultados:
```bash
docker compose exec postgres psql -U ar -d ar -c "SELECT * FROM gold_diario ORDER BY dia DESC, cidade;"
```
- Demonstrar os retries: `SIMULAR_FALHA=1 docker compose up` (PowerShell: `$env:SIMULAR_FALHA="1"; docker compose up`).
- Recomeçar do zero: `docker compose down -v`.

A senha do banco no compose serve apenas para execução local.

## Vídeo
Link: https://www.youtube.com/watch?v=LvC_tY4Amv0
Acesso: vídeo não listado no YouTube; basta abrir o link.

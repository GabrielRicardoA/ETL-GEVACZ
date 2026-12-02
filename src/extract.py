import os
from datetime import date, timedelta

import pandas as pd
import requests
from prefect import task
from prefect.cache_policies import NO_CACHE

# Open-Meteo (API pública e gratuita, sem chave): histórico diário de chuva no Recife
OPEN_METEO_URL = "https://archive-api.open-meteo.com/v1/archive"
RECIFE = {"latitude": -8.05, "longitude": -34.90}
DATA_INICIO_CHUVA = "2024-01-01"  # mesmo período dos dados de monitoramento


class Extract():
    def __init__(self):
        self.pasta = os.path.dirname(os.path.abspath(__file__))  # pasta src/

    @task(cache_policy=NO_CACHE)
    def extract_csv(self, nome_arquivo, sep=","):
        caminho = os.path.join(self.pasta, nome_arquivo)
        return pd.read_csv(caminho, sep=sep, encoding="utf-8-sig", low_memory=False)

    # a API às vezes demora ou responde com erro; o Prefect tenta de novo sozinho
    @task(cache_policy=NO_CACHE, retries=3, retry_delay_seconds=15)
    def extract_api(self, data_inicio=DATA_INICIO_CHUVA, data_fim=None):
        # o arquivo histórico só tem dados até ~ontem
        data_fim = data_fim or (date.today() - timedelta(days=1)).isoformat()
        parametros = {
            **RECIFE,
            "start_date": data_inicio,
            "end_date": data_fim,
            "daily": "precipitation_sum,rain_sum,precipitation_hours",
            "timezone": "America/Recife",
        }

        resposta = requests.get(OPEN_METEO_URL, params=parametros, timeout=60)
        resposta.raise_for_status()
        dados = resposta.json()  # se vier algo que não é JSON, dá erro e o Prefect tenta de novo

        # "daily" vem como listas paralelas: {"time": [...], "precipitation_sum": [...], ...}
        # cada dia vira uma linha; as colunas ficam com os nomes originais da API (bronze = bruto)
        df = pd.DataFrame(dados["daily"])
        df["latitude"] = dados["latitude"]
        df["longitude"] = dados["longitude"]
        df["unidade_precipitacao"] = dados["daily_units"]["precipitation_sum"]

        print(f"{len(df)} dias de chuva baixados da Open-Meteo ({data_inicio} a {data_fim})!")
        return df

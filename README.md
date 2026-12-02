# ETL Ovitrampas — Recife

Pipeline ETL em Python que leva os dados de **ovitrampas** (armadilhas de monitoramento de ovos do *Aedes aegypti*) de arquivos CSV, junto com a **chuva diária no Recife** vinda da API pública [Open-Meteo](https://open-meteo.com/), para dois bancos na nuvem, seguindo a ideia de camadas **Bronze → Silver**:

- **Bronze** — dados brutos, exatamente como vieram do CSV ou da API, salvos no **MongoDB** (banco `OVITRAMPAS`).
- **Silver** — dados limpos e tipados, salvos no **PostgreSQL (Neon)**, prontos para consulta e análise.

## Arquitetura

```mermaid
flowchart LR
    subgraph Fontes["📄 Fontes"]
        C1[cadastro_2026.csv]
        C2[monitoramento.csv]
        A1[API Open-Meteo<br/>chuva diária Recife]
    end

    subgraph Pipeline["⚙️ src/main.py — flow Prefect etl-ovitrampas"]
        E[Extract<br/>extract.py<br/><i>extract_csv / extract_api</i>]
        LB[Load.load_mongo<br/>load.py]
        T[Transform<br/>transform.py<br/><i>limpeza e tipagem</i>]
        LS[Load.load_neon<br/>load.py<br/><i>COPY em lote</i>]
    end

    subgraph Bronze["🥉 Camada Bronze"]
        M[(MongoDB Atlas<br/>db: OVITRAMPAS<br/>coleções: cadastro, monitoramento, chuva)]
    end

    subgraph Silver["🥈 Camada Silver"]
        N[(PostgreSQL Neon<br/>tabelas: cadastro, monitoramento, chuva)]
    end

    C1 --> E
    C2 --> E
    A1 -- HTTP GET JSON --> E
    E -- DataFrame bruto --> LB
    LB -- insert_many --> M
    M -- find --> T
    T -- DataFrame silver --> LS
    LS -- COPY FROM STDIN --> N
```

Versão em texto (para onde o Mermaid não renderiza):

```
 Fontes                           MongoDB (Bronze)                     Neon/Postgres (Silver)
┌──────────────────┐            ┌──────────────────┐                 ┌──────────────────┐
│ cadastro_2026.csv│──Extract──▶│  OVITRAMPAS      │──Transform────▶ │ tabela cadastro  │
│ monitoramento.csv│ (pandas/   │  ├ cadastro      │  (limpa/tipa)   │ tabela           │
│ API Open-Meteo   │  requests) │  ├ monitoramento │        │        │   monitoramento  │
└──────────────────┘     │      │  └ chuva         │        │        │ tabela chuva     │
                         │      └──────────────────┘        │        └──────────────────┘
                         └── load_mongo ───────▲            └── load_neon (COPY) ──▲
```

### Fluxo (para cada tabela)

1. **Extract** — [src/extract.py](src/extract.py):
   - `extract_csv` lê o CSV da pasta `src/` com `pandas` (`utf-8-sig`, para lidar com o BOM);
   - `extract_api` chama a API de histórico da **Open-Meteo** (`archive-api.open-meteo.com/v1/archive`, gratuita e sem chave) para as coordenadas do Recife, de `2024-01-01` (mesmo período do monitoramento) até ontem. O JSON `daily` vira um DataFrame com um dia por linha, mantendo os nomes originais da API (`time`, `precipitation_sum`, `rain_sum`, `precipitation_hours`). Se a API falhar ou demorar, o Prefect tenta de novo (`retries=3`).
2. **Load Bronze** — [src/load.py](src/load.py) `load_mongo` troca `NaN` por `None`, apaga a coleção antiga (`delete_many`) e insere tudo de novo (`insert_many`). A carga é **full refresh**: rodar de novo não duplica dados.
3. **Transform** — [src/transform.py](src/transform.py) lê a coleção bronze do Mongo e:
   - padroniza textos (`strip`) e coloca `bairro`, `id_ovt` e `bairro_area` em MAIÚSCULAS;
   - converte inteiros (`Int64`, que aceita nulo), coordenadas (`float`) e datas (`AAAA-MM-DD`); valores inválidos viram nulo em vez de quebrar o pipeline;
   - remove linhas duplicadas.
   - para a `chuva` (método `transform_chuva`): renomeia as colunas para português (`data`, `precipitacao_mm`, `chuva_mm`, `horas_precipitacao`), converte a data e os números, adiciona `cidade = RECIFE`, remove dias sem medição e duplicados por data.
4. **Load Silver** — `load_neon` recria a tabela no Postgres (`to_sql` só com o cabeçalho, `if_exists="replace"`) e manda os dados com `COPY ... FROM STDIN`, bem mais rápido que um `INSERT` por linha.

## Orquestração (Prefect)

O pipeline é orquestrado com o [Prefect](https://www.prefect.io/):

- [src/main.py](src/main.py) define o **flow** `etl-ovitrampas` (`@flow(log_prints=True)`), que percorre as tabelas e chama cada etapa.
- Cada etapa é uma **task** do Prefect (`@task(cache_policy=NO_CACHE)`): `Extract.extract_csv`, `Extract.extract_api`, `Load.load_mongo`, `Transform.transform_to_silver` e `Load.load_neon`. O `NO_CACHE` faz toda execução processar os dados de novo, sem reaproveitar resultados anteriores.
- Os `print` das etapas aparecem nos logs do Prefect, junto com o estado de cada task.
- **Agendamento diário:** com `--agendar`, o script fica rodando e executa o flow todo dia às **06:00** (constante `HORA_EXECUCAO`). Se uma execução falhar, o erro é registrado e o agendamento continua. O agendamento é feito em Python porque o `.serve(cron=...)` não agenda nada no servidor temporário do Prefect.
- No Windows, o `main.py` silencia um `ConnectionResetError [WinError 10054]` inofensivo do asyncio, que aparecia quando o servidor temporário do Prefect era encerrado.

## Dados

| Tabela | Arquivo | Linhas (aprox.) | Conteúdo |
|---|---|---|---|
| `cadastro` | `cadastro_2026.csv` | ~2,9 mil | Cadastro e georreferenciamento de cada ovitrampa (id, bairro, distrito, endereço, latitude/longitude, agente, data de cadastro) |
| `monitoramento` | `monitoramento.csv` | ~163 mil | Leituras por ciclo: ovitrampa, ciclo, datas de campo/laboratório/digitação, técnico e **número de ovos** |
| `chuva` | API Open-Meteo | ~1 mil (1 por dia) | Chuva diária no Recife desde 2024: `data`, `precipitacao_mm`, `chuva_mm`, `horas_precipitacao`, coordenadas |

As duas tabelas de ovitrampas se ligam pela coluna `id_ovt` (ex.: `REC 1001`). A `chuva` se liga ao `monitoramento` pela data (`chuva.data` × `monitoramento.data_campo`), o que permite cruzar chuva e número de ovos.

> **Atenção:** em `cadastro` o id vem com espaço (`REC 1001`) e em `monitoramento` sem (`REC1001`). A transformação atual só faz `strip` e maiúsculas, então um *join* direto por `id_ovt` pode não casar — vale normalizar (ex.: remover espaços) antes de cruzar as tabelas.

## Estrutura do projeto

```
ETL-GEVACZ/
├── requirements.txt     # dependências
└── src/
    ├── .env             # credenciais (NÃO versionar)
    ├── main.py          # orquestrador: flow Prefect + agendamento diário
    ├── extract.py       # classe Extract   → lê CSV e a API Open-Meteo
    ├── transform.py     # classe Transform → bronze (Mongo) → silver (DataFrame)
    ├── load.py          # classe Load      → grava no Mongo e no Neon
    ├── cadastro_2026.csv    # NÃO versionado (LGPD) — colocar manualmente
    └── monitoramento.csv    # NÃO versionado (LGPD) — colocar manualmente
```

> **Dados não incluídos (LGPD):** os arquivos `cadastro_2026.csv` e `monitoramento.csv` contêm dados pessoais e **não estão no repositório** (estão no `.gitignore`). Antes de rodar o ETL, obtenha esses arquivos com o responsável pelo projeto e coloque-os na pasta `src/`. Sem eles, o pipeline falha na etapa de extração.

## Como rodar

### 1. Ambiente e dependências

```bash
python -m venv .venv
# Windows
.venv\Scripts\activate
# Linux/macOS
source .venv/bin/activate

pip install -r requirements.txt
```

Dependências: `pandas`, `pymongo`, `python-dotenv`, `sqlalchemy`, `certifi`, `psycopg[binary]`, `prefect`, `requests`.

### 2. Variáveis de ambiente

Crie o arquivo `.env` com:

```env
MONGODB_uri=mongodb+srv://<usuario>:<senha>@<cluster>.mongodb.net/
DATABASE_URL=postgresql+psycopg://<usuario>:<senha>@<host>.neon.tech/<banco>?sslmode=require
```

- `MONGODB_uri` — string de conexão do MongoDB Atlas (camada bronze).
- `DATABASE_URL` — string de conexão do Neon. Use o prefixo `postgresql+psycopg://` para o SQLAlchemy usar o driver `psycopg` (v3), que é o que o `COPY` em `load.py` espera.

### 3. Arquivos de dados

Coloque `cadastro_2026.csv` e `monitoramento.csv` na pasta `src/`. Eles não vêm com o repositório por conterem dados pessoais (LGPD). Veja o aviso em [Estrutura do projeto](#estrutura-do-projeto).

### 4. Executar

Na raiz do projeto, para rodar o ETL **uma vez**:

```bash
python src/main.py
# ou
python -m src.main
```

Para deixar rodando com **execução diária às 06:00** (Ctrl+C para parar):

```bash
python src/main.py --agendar
```

Saída esperada (além dos logs do Prefect):

```
--- ETL: cadastro ---
2874 registros inseridos na coleção 'cadastro'!
dados de 'cadastro' transformados em silver!
salvando 'cadastro' no Neon...
... registros salvos no Neon na tabela 'cadastro'!
--- ETL: monitoramento ---
...
--- ETL: chuva ---
1065 dias de chuva baixados da Open-Meteo (2024-01-01 a 2026-11-30)!
1065 registros inseridos na coleção 'chuva'!
...
ETL finalizado!
```

## Adicionando uma nova tabela

1. Coloque o CSV em `src/`.
2. Registre no dicionário `tabelas` em [src/main.py](src/main.py):
   ```python
   tabelas = {
       "cadastro": "cadastro_2026.csv",
       "monitoramento": "monitoramento.csv",
       "chuva": "api",
       "nova_tabela": "novo_arquivo.csv",
   }
   ```
   O valor `"api"` faz o flow usar `Extract.extract_api` em vez de ler um CSV.
3. Em `Transform.transform_to_silver`, adicione um bloco `elif tabela == "nova_tabela":` com as conversões específicas dela. As colunas comuns (`arquivo`, `aba`, `bairro`, `id_ovt`, `agente_matricula`, `linha`, `ano`, `distrito`, `qt`) são tratadas para todas as tabelas e precisam existir no CSV.

## Observações

- Cada execução **substitui** os dados nos dois bancos (Mongo: `delete_many`; Neon: `if_exists="replace"`).
- O `.env` contém credenciais: nunca faça commit dele.

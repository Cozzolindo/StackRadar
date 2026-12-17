# StackRadar

Pipeline ELT que coleta vagas de TI remotas da API pública do [Remotive](https://remotive.com/api/remote-jobs) e as organiza em uma arquitetura medalhão (bronze → silver → gold), usando PySpark e Delta Lake.

> Projeto de portfólio/estudo. Status atual: **bronze**, **silver** e **gold** implementados e o pipeline roda em **Docker**. Orquestração com Airflow e dashboard ainda não existem.

## Arquitetura

```
API Remotive ──► ingestion/extract_remote.py ──► data/bronze/remotive/ingestion_date=YYYY-MM-DD/*.json
                                                          │
                                                          ▼
                                       transformations/silver_jobs.py (PySpark)
                                                          │
                                                          ▼
                                              data/silver/jobs/  (tabela Delta)
                                                          │
                                                          ▼
                 seeds/fx_rates.csv ──► transformations/gold_jobs.py (PySpark)
                                                          │
                                                          ▼
                    data/gold/{jobs, salary_bands, tag_demand, jobs_by_location}/  (tabelas Delta)
```

| Camada | O que contém | Como é gravada |
|---|---|---|
| **Bronze** | Resposta completa da API, sem alterações, mais metadados da coleta (`source`, `ingested_at`, `http_status`, `record_count`, `payload_hash`). | Um arquivo JSON por coleta. Se o conteúdo for idêntico ao da última coleta do dia, nada é gravado. |
| **Silver** | Uma linha por vaga `(source, job_id)`, com tipos corrigidos, textos limpos, `tags` e localizações em arrays e salário separado em mínimo, máximo, moeda e período. A descrição da vaga fica só na bronze. | `MERGE` em tabela Delta. Rodar duas vezes com os mesmos dados não duplica nada. |
| **Gold** | Tabelas prontas para o dashboard: salário convertido para reais (R$) por mês, faixas salariais, demanda por tecnologia, vagas por região e tempo de vida das vagas. | Recalculada inteira a partir da silver a cada execução (`overwrite`). Rodar duas vezes dá o mesmo resultado. |

A tabela silver também guarda `first_seen_at`, `last_seen_at` e `last_updated_at`, o que permite saber por quanto tempo cada vaga ficou publicada e quando ela mudou.

A localização exigida vem da API como texto livre (`"Americas, LATAM, Canada"`). A silver guarda o texto original em `candidate_required_location` e a lista em `required_locations` (`["Americas", "LATAM", "Canada"]`): separada por vírgula, sem espaços nas pontas, sem itens vazios ou repetidos. Sem localização, a lista fica vazia, como em `tags`.

Colunas de salário da silver:

| Coluna | Exemplo (`"$3.5k–$5k/month"`) | Observação |
|---|---|---|
| `salary_raw` | `$3.5k–$5k/month` | Texto original da API. |
| `salary_min` / `salary_max` | `3500.0` / `5000.0` | Valor único (`"$14/hour"`) preenche os dois. |
| `salary_currency` | `USD` | Pelo símbolo ou código: USD, BRL (`R$`), EUR, GBP, CAD, AUD. |
| `salary_period` | `month` | `hour`, `month`, `year` ou nulo quando não dá para saber. Entende inglês e português (`/hora`, `por mês`, `mensal`, `por ano`). |

Tabelas da gold:

| Tabela | Uma linha por | Principais colunas |
|---|---|---|
| `jobs` | vaga | `salary_min_brl_month`, `salary_max_brl_month`, `salary_mid_brl_month`, `salary_band`, `fx_rate_to_brl`, `days_online`, `is_active`, além dos valores originais de salário |
| `salary_bands` | faixa × categoria × tipo de contrato | `jobs`, `avg_salary_mid_brl_month`, `min_salary_brl_month`, `max_salary_brl_month` |
| `tag_demand` | tecnologia (tag) | `jobs`, `active_jobs`, `jobs_with_salary`, `avg_salary_mid_brl_month` |
| `jobs_by_location` | região × categoria × tipo de contrato | `jobs`, `active_jobs`. Uma vaga conta uma vez em cada região de `required_locations`; sem localização, entra como `Unspecified` |

Faixas salariais (R$ por mês, pelo ponto médio entre mínimo e máximo): `< 5k`, `5k-10k`, `10k-15k`, `15k-20k`, `20k-30k`, `30k-50k`, `50k+`. A coluna `salary_band_order` serve para ordenar as faixas no dashboard.

## Estrutura do projeto

```
functions/
  config.py            caminhos das camadas e fuso horário
  utils.py             hash, nomes de arquivo, escrita atômica, sessão HTTP com retry e timeout
  spark.py             cria a SparkSession com Delta Lake
ingestion/
  extract_remote.py    camada bronze: busca na API e grava o JSON
transformations/
  silver_jobs.py       camada silver: lê o bronze, limpa, interpreta o salário, valida e faz o MERGE
  gold_jobs.py         camada gold: converte o salário, monta as faixas e as agregações para o dashboard
seeds/
  fx_rates.csv         cotações fixas usadas pela gold para converter para reais
tests/                 testes com pytest (os da silver sobem um Spark local)
pipeline.py            rotina principal: roda bronze → silver → gold e imprime as tabelas de saída
rotina_pricipal.ipynb  notebook que chama o pipeline.py e mostra as tabelas de cada camada
data/                  dados gerados (ignorado pelo git)
Dockerfile             imagem com Python, Java, dependências, jars do Delta e o código
docker-compose.yml     serviço pipeline, com a pasta data/ montada no container
.dockerignore          o que não entra no build (.venv, data/, .git...)
```

## Pré-requisitos

- Python 3.10 ou superior
- Java 17 ou superior, exigido pelo Spark (`java -version` para conferir)

No Ubuntu/WSL:

```bash
sudo apt update && sudo apt install -y openjdk-17-jdk
```

## Instalação

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

Ative o ambiente virtual (`source .venv/bin/activate`) em todo terminal novo. Sem isso, o `python` usado não terá as dependências e você verá erros como `ModuleNotFoundError: No module named 'delta'`. Se preferir não ativar, use `.venv/bin/python` no lugar de `python`.

## Como executar

Rode sempre a partir da raiz do projeto e use `python -m`, para que os imports de `functions.*` funcionem.

**Rotina principal: as três camadas de uma vez**

```bash
python -m pipeline                 # coleta da API, silver e gold
python -m pipeline --show          # o mesmo, e imprime as tabelas de saída de cada camada
python -m pipeline --skip-extract  # não chama a API; recalcula silver e gold a partir da bronze em disco
```

Roda tudo numa única sessão Spark e para na primeira etapa que falhar. É o que o cron executa, e é o que o notebook chama. As seções abaixo mostram como rodar cada camada separadamente.

**1. Bronze: coletar vagas da API**

```bash
python -m ingestion.extract_remote
```

Cria `data/bronze/remotive/ingestion_date=<hoje>/remotive_<timestamp>.json` e o arquivo `_last_hash`. Rodando de novo sem que a API tenha mudado, o log informa que o conteúdo não mudou e nenhum arquivo novo é criado.

**2. Silver: transformar em tabela Delta**

```bash
python -m transformations.silver_jobs --date 2026-10-21   # processa uma data
python -m transformations.silver_jobs                      # processa todo o bronze
```

Rode a bronze antes, pois a silver precisa de arquivos para ler. Na primeira execução o Spark baixa os jars do Delta, o que leva um ou dois minutos. O resultado fica em `data/silver/jobs/`, e o log final informa quantas vagas foram processadas.

**3. Gold: tabelas para o dashboard**

```bash
python -m transformations.gold_jobs
```

Lê a silver inteira e as cotações de `seeds/fx_rates.csv`, e regrava as quatro tabelas em `data/gold/`. O log informa quantas linhas cada tabela recebeu.

**4. Consultar o resultado**

```bash
python - <<'EOF'
from functions.spark import get_spark
from functions.config import gold_path, silver_path

spark = get_spark("inspect")
df = spark.read.format("delta").load(str(silver_path("jobs")))
df.printSchema()
df.select("job_id", "title", "company_name", "category", "first_seen_at", "last_seen_at").show(10, truncate=False)
df.select("job_id", "salary_raw", "salary_min", "salary_max", "salary_currency", "salary_period").show(10, truncate=False)

gold = spark.read.format("delta").load(str(gold_path("jobs")))
gold.select("job_id", "salary_raw", "salary_mid_brl_month", "salary_band", "days_online", "is_active").show(10, truncate=False)
spark.stop()
EOF
```

**5. Notebook**

O `rotina_pricipal.ipynb` é a rotina principal em formato de notebook. Ele executa o `pipeline.py` (com a opção de não chamar a API) e imprime, uma célula por camada, as tabelas de saída da bronze, da silver e das quatro tabelas gold. O notebook não tem lógica própria: tudo vem do `pipeline.py`.

Ele precisa rodar no Python do WSL, onde estão o Java e o `.venv`. Com o Python do Windows, o Spark falha com `JAVA_GATEWAY_EXITED`, porque não encontra o Java.

No VS Code:

1. Instale a extensão **WSL** (`ms-vscode-remote.remote-wsl`).
2. Abra o projeto com `code .` em um terminal Ubuntu. O canto inferior esquerdo deve mostrar **WSL: Ubuntu**.
3. Instale as extensões Python e Jupyter também no WSL ("Install in WSL: Ubuntu").
4. Em **Select Kernel**, escolha `.venv/bin/python`.

Sem VS Code: `source .venv/bin/activate && jupyter lab`.

**6. Agendamento diário com cron (provisório)**

Enquanto o Airflow não existe, o `cron` do Linux roda bronze, silver e gold uma vez por dia, para ir acumulando histórico. Ele já vem instalado no Ubuntu do WSL. Para conferir se está ativo, use `service cron status`.

Abra o agendador com `crontab -e` e adicione a linha abaixo, que roda todo dia às 12h:

```
0 12 * * *  cd /mnt/e/Study/pyJobData/pyJobData && mkdir -p logs && .venv/bin/python -m pipeline >> logs/pipeline.log 2>&1
```

- Os cinco campos são minuto, hora, dia do mês, mês e dia da semana. `0 12 * * *` significa "todo dia às 12h00".
- O cron usa o caminho completo do `.venv/bin/python` porque não ativa o ambiente virtual.
- O `pipeline` para na primeira etapa que falhar, então a gold nunca é recalculada sobre uma silver com erro. Uma camada nova entra no `pipeline.py`, sem mudar o crontab.
- A saída vai para `logs/pipeline.log`, que o git ignora (`*.log`). Para acompanhar, use `tail -f logs/pipeline.log`.
- Para ver o agendamento atual, use `crontab -l`.

Limitações:

- O cron só roda enquanto o WSL estiver ligado. Se o PC estiver desligado ou o WSL fechado na hora marcada, aquela coleta não acontece e não é recuperada depois. Por isso o histórico pode ter falhas em alguns dias.
- O agendamento fica no `crontab` do usuário, fora do repositório. Ele precisa ser configurado à mão em cada máquina.
- É uma solução temporária. Quando a DAG do Airflow estiver pronta, remova a linha com `crontab -e`.

**7. Rodar com Docker**

Só é preciso ter o Docker instalado: o Java, o Python e as dependências já vêm dentro da imagem.

```bash
docker compose build                                                   # constrói a imagem (a primeira vez demora alguns minutos)
docker compose run --rm pipeline                                       # bronze -> silver -> gold
docker compose run --rm pipeline python -m pipeline --skip-extract --show  # sem chamar a API, imprimindo as tabelas
docker compose run --rm pipeline bash                                  # terminal dentro do container, para investigar
```

- A pasta `data/` do projeto é montada em `/app/data` no container (bind mount). Os dados sobrevivem ao container e são os mesmos usados pelo `.venv`, pelo notebook e pelo cron.
- Depois de mudar o código, rode `docker compose build` de novo. Só as últimas camadas são refeitas, então leva segundos.
- Não rode o container no mesmo horário do cron: duas escritas simultâneas na mesma tabela Delta podem conflitar.

## Testes

```bash
pytest -q                      # todos (os testes de Spark levam cerca de 1 minuto)
pytest -q -m "not spark"       # só os rápidos, sem Spark
```

Sem Java instalado, os testes de Spark são pulados automaticamente.

## Configuração

| Variável | Padrão | Função |
|---|---|---|
| `STACKRADAR_DATA_DIR` | `<projeto>/data` | Pasta raiz onde bronze e silver são gravadas. |

## Decisões de projeto

- **Pastas `ingestion_date=AAAA-MM-DD`**: o Spark reconhece esse formato como partição e cria a coluna `ingestion_date` sozinho.
- **Nomes de arquivo sem `:`**: o Spark/Hadoop não aceita dois-pontos em caminhos.
- **`_last_hash` com `_` no início**: o Spark ignora arquivos que começam com `_`, então ele não é lido como dado.
- **Escrita atômica**: os arquivos são gravados em `.tmp` e depois renomeados. Uma falha no meio não deixa arquivo pela metade.
- **Relógio lido uma vez por coleta**: a data da pasta e o horário do arquivo sempre concordam, mesmo perto da meia-noite.
- **Salário interpretado na silver**: o texto livre da API (por exemplo `"$35,3k- $52k"`, `"$14 - $20/hour"` ou `"R$ 8.000,00/mês"`) vira `salary_min`, `salary_max`, `salary_currency` e `salary_period` (`hour`, `month` ou `year`). Os valores ficam no período e na moeda anunciados. Anualizar e montar as faixas salariais fica para a gold. Sem período escrito, só valores a partir de 10 mil são tratados como anuais; abaixo disso, `salary_period` fica nulo. O texto original continua em `salary_raw`.
- **Gold em salário mensal e em reais**: o mês e o real são o padrão no Brasil, e os valores do dashboard saem em R$. Os valores originais (moeda e período anunciados) continuam ao lado dos convertidos. A conversão usa 173,33 horas por mês (40h × 52 semanas ÷ 12), a jornada das vagas remotas internacionais, e não as 220h da CLT. Salário anual é dividido por 12, sem 13º, porque as vagas seguem o formato americano.
- **Cotações fixas em `seeds/fx_rates.csv`**: preenchidas uma vez a partir da API Frankfurter (dados do Banco Central Europeu), com uma linha para cada moeda que o parser da silver reconhece. `rate_to_brl` é quantos reais vale 1 unidade da moeda; o BCE publica as cotações em relação ao euro, a Frankfurter as entregou com base no dólar, e o valor em reais foi calculado cruzando essas cotações. A API não faz parte do pipeline. Para atualizar as cotações, edite o arquivo; `rate_date` mostra de quando elas são. Vagas em moeda sem cotação continuam na gold, com os valores convertidos nulos.
- **Vaga ativa**: `is_active` indica se a vaga apareceu na coleta mais recente registrada na silver. Como a bronze não grava nada quando a API não mudou, `last_seen_at` só avança em dias com alguma mudança. Por isso `days_online` pode ficar abaixo do tempo real.
- **Colunas novas em tabela existente**: a silver adiciona com `ALTER TABLE` as colunas do schema que ainda não existem na tabela Delta. Como elas entram no `record_hash`, rodar a silver de novo sobre todo o bronze preenche as linhas antigas.
- **Imagem autossuficiente**: os jars do Delta são baixados durante o build e ficam na imagem, então o container não depende da internet (nem do Maven Central) para iniciar. Esse passo fica antes da cópia do código, para não ser refeito a cada mudança num `.py`.
- **Dados fora do container**: o container é descartável e os dados não. Por enquanto eles ficam num bind mount da pasta `data/`, simples e fácil de inspecionar. É uma solução provisória: o destino é um object storage (ver próximos passos), sem etapa intermediária com volume nomeado.
- **Datas da API tratadas como UTC**: o Remotive envia `publication_date` sem fuso horário e o código assume UTC. Isso ainda não foi confirmado.

## Próximos passos

Nesta ordem:

1. **Airflow** no `docker-compose.yml` (com Postgres), com uma DAG diária `extract_remotive >> silver_jobs >> gold_jobs` substituindo o cron provisório. Junto com ela:
   - alertas de falha (por exemplo, e-mail quando uma task quebrar);
   - checagens de data quality declaradas (por exemplo, silver sem `job_id` nulo e gold com linhas), formalizando o que o `validate()` da silver já faz.
2. **Dashboard** em cima das tabelas gold.
3. **CI com GitHub Actions**: pytest, ruff e o build da imagem Docker.
4. **Object storage (AWS S3)** para o data lake, no lugar do bind mount da pasta `data/`, com o bucket criado via **Terraform** (infraestrutura como código). O código já lê os caminhos de `STACKRADAR_DATA_DIR`, então a troca é de configuração: apontar a variável para `s3a://...`, adicionar os jars `hadoop-aws` na imagem e passar as credenciais por variável de ambiente (nunca na imagem).
5. **Databricks**, lendo e gravando no mesmo S3: migrar o pipeline como uma "versão 2" e comparar com a versão Docker + Airflow, ou manter o Airflow orquestrando e disparando jobs no Databricks.
6. **Segunda fonte de vagas: LinkedIn**, para trazer dados reais do mercado (inclusive o brasileiro) e validar que o padrão de extração se generaliza. Usará as páginas públicas de vagas do LinkedIn (sem login), apenas para estudo e sem fins comerciais, com estes cuidados:
   - pouco volume: uma busca por dia, de 1 a 3 páginas (10 a 30 vagas);
   - fonte desligada por padrão, ativada por variável de ambiente;
   - só dados da vaga (título, empresa, local, data, senioridade), nada sobre pessoas;
   - dados coletados fora do git, e o dashboard publicado mostra só agregados;
   - aviso no README de que o acesso automatizado contraria os [termos de uso do LinkedIn](https://www.linkedin.com/legal/user-agreement) (§ 8.2).

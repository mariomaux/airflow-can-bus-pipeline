# Pré-processamento de dados CAN-bus orquestrado com Apache Airflow

Pipeline que prepara dados de direção extraídos do barramento CAN de um veículo para uso em aprendizado de máquina. As transformações seguem o artigo:

> Park, K. H.; Kim, H. K. *This Car is Mine!: Automobile Theft Countermeasure Leveraging Driver Identification with Generative Adversarial Networks.* arXiv:1911.09870, 2019. https://arxiv.org/abs/1911.09870

O pipeline é orquestrado com **Apache Airflow 3**, roda inteiramente em **Docker** e processa o janelamento em **paralelo**.

---

## Sumário

1. [Estrutura do projeto](#estrutura-do-projeto)
2. [Requisitos extraídos do artigo](#requisitos-extraídos-do-artigo)
3. [Adaptações em relação ao artigo](#adaptações-em-relação-ao-artigo)
4. [Como executar](#como-executar)
5. [Parâmetros do pipeline](#parâmetros-do-pipeline)
6. [Saídas](#saídas)
7. [Resultados](#resultados)
8. [Problemas comuns](#problemas-comuns)

---

## Estrutura do projeto

```
airflow-demo/
├── docker-compose.yaml     # compose oficial do Airflow + volume da pasta data
├── .env.example            # modelo do .env (copie para .env)
├── .gitignore
├── README.md
├── dags/
│   └── pipeline_can.py     # o DAG e as funções de transformação
└── data/
    ├── raw/                # CSV de entrada (baixado do IEEE DataPort)
    ├── tmp/                # arquivos intermediários de cada etapa
    └── processed/          # CSV final e relatório de tempos
```

## Requisitos extraídos do artigo

| # | Requisito | Origem no artigo | Tarefa no DAG |
|---|---|---|---|
| 1 | Dados brutos com 51 atributos, coletados a 1 Hz via OBD-II | Seção de aquisição de dados | `extrair` |
| 2 | Para cada par de atributos com \|correlação\| > 0,95, remover um deles | Seleção de atributos (filtro de correlação) | `filtro_correlacao` |
| 3 | Remover atributos não influentes: (1) com valores faltantes em todo o trajeto, (2) que não variam entre motoristas, (3) com valor agregado e desvio padrão iguais a zero | Seleção de atributos (filtro de não influentes) | `filtro_nao_influentes` |
| 4 | Normalização min-max: `X_norm = (X − min) / (max − min)`, levando cada atributo para [0, 1] | Normalização | `normalizar` |
| 5 | Janela deslizante fixa de 33 segundos; cada janela é uma amostra | Janelamento | `planejar_blocos` + `janelamento` |

## Adaptações em relação ao artigo

- **Arquivo único.** A atividade pede o uso de um único CSV. Foi usado `ThisCarIsMine/B/All_6.csv` em vez do `All_1.csv` sugerido como exemplo. O nome do arquivo é um parâmetro do DAG, então o pipeline funciona com qualquer CSV do dataset.
- **Regra "não varia entre motoristas" não aplicada.** Ela exige dados de vários motoristas para comparação. Com um único arquivo, o filtro de não influentes remove colunas **totalmente vazias** e colunas **constantes** (desvio padrão zero). Essa regra cobre a regra (3) do artigo e também evita divisão por zero na normalização.
- **Passo (stride) entre janelas = 1 s.** O artigo não informa esse valor. Ele é um parâmetro do DAG (`passo`).
- **Formato do CSV final.** Cada janela de 33 s é "achatada" em uma linha (formato largo), com colunas `atributo_t00` … `atributo_t32`.
- **Qual atributo do par correlacionado é removido.** O artigo não especifica. Aqui, mantém-se o atributo que aparece primeiro no arquivo e remove-se o seguinte. Por isso o conjunto final não é idêntico ao do artigo (por exemplo, `car_speed` foi removido por ter correlação acima de 0,95 com `wheel_velo_frontleft`).

## Como executar

### Pré-requisitos

- **Docker Desktop** com pelo menos 4 GB de memória disponíveis (8 GB recomendado). No Windows com WSL 2, a memória é definida no arquivo `%UserProfile%\.wslconfig`:
  ```ini
  [wsl2]
  memory=5GB
  ```
  Depois de criar ou alterar o arquivo, feche o Docker Desktop, rode `wsl --shutdown`, espere uns 10 segundos e abra o Docker Desktop de novo.

### 1. Clonar o projeto e criar o `.env`

```powershell
git clone https://github.com/mariomaux/airflow-can-bus-pipeline.git airflow-demo
cd airflow-demo
Copy-Item .env.example .env
```

### 2. Baixar o dataset

1. Acesse https://ieee-dataport.org/open-access/car-mine-driver-pattern-dataset-extracted-can-bus (pode exigir uma conta gratuita).
2. Extraia o arquivo baixado.
3. Copie `ThisCarIsMine/B/All_6.csv` para `data/raw/`.

### 3. Inicializar o Airflow (só na primeira vez)

```powershell
docker compose up airflow-init
```

Espere aparecer `airflow-init-1 exited with code 0` e pressione `Ctrl + C`.

### 4. Ligar o Airflow

```powershell
docker compose up -d
docker compose ps    # repita até os serviços aparecerem como "healthy"
```

Abra http://localhost:8080 (usuário `airflow`, senha `airflow`).

### 5. Executar o pipeline

1. Em **Dags**, abra `pipeline_can`.
2. Clique em **Acionar**, confira os parâmetros e confirme.
3. Acompanhe a execução pela Grade, pelo Grafo ou pelo Gantt.

### Desligar

```powershell
docker compose down
```

## Parâmetros do pipeline

| Parâmetro | Padrão | Descrição |
|---|---|---|
| `arquivo` | `All_6.csv` | Nome do CSV dentro de `data/raw` |
| `limiar_correlacao` | `0.95` | Limiar de \|correlação\| (valor do artigo) |
| `tamanho_janela` | `33` | Tamanho da janela em segundos (valor do artigo) |
| `passo` | `1` | Passo entre janelas (não informado no artigo) |
| `n_blocos` | `4` | Número de blocos processados em paralelo no janelamento |

## Saídas

Em `data/processed/`:

- **`All_6_processado.csv`**: dataset final pronto para aprendizado de máquina. Cada linha é uma janela de 33 s, com as colunas `janela_id`, `inicio_s` e `atributo_tNN`.
- **`All_6_tempos.csv`**: tempo de processamento de cada etapa, medido dentro do código, com uma comparação entre o janelamento em paralelo e o equivalente sequencial.

Em `data/tmp/All_6/`: o resultado intermediário de cada etapa, útil para conferência.

## Resultados

Execução com o arquivo `All_6.csv` e os parâmetros padrão.

### Dados

| Etapa | Colunas | Observação |
|---|---|---|
| Arquivo bruto | 51 | 2.296 linhas (≈ 38 min de direção), sem valores faltantes |
| Após o filtro de correlação | 39 | 12 removidas |
| Após o filtro de não influentes | 29 | 10 removidas por serem constantes, nenhuma vazia |
| CSV final | 959 | 2.264 janelas × (29 atributos × 33 s + 2 colunas de identificação) |

O artigo terminou com 32 atributos. A diferença vem das adaptações descritas acima.

**Removidas por correlação (12):** `accelerator_position`, `throttle_position`, `throttle_position_abs`, `engine_torque_revised`, `engine_torque`, `calculation_overhead`, `engine_torque_max`, `wheel_velo_backright`, `wheel_velo_frontright`, `wheel_velo_backleft`, `torque_converter_turbin_speed`, `car_speed`.

**Removidas por serem constantes (10):** `accelerator_position_filtered`, `engine_pressure_maintanance_time`, `fuel_pressure`, `flywheel_torque_revised`, `flywheel_torque`, `torque_transform_coeff`, `target_engine_velocity_lockup`, `glow_plug_limit_request`, `clutch_check`, `brake_sylinder`.

**Atributos finais (29):** `fuel_usage`, `short_fuel_bank`, `inhale_pressure`, `reduce_block_fuel`, `block_fuel`, `long_fuel_bank`, `engine_speed`, `friction_torque`, `current_fire_timing`, `cooling_temperature`, `engine_idle_slippage`, `engine_torque_min`, `standard_torque_ratio`, `fire_angle_delay_tcu`, `engine_torque_limit_tcu`, `engine_velocity_increase_tcu`, `compressor_activation`, `torque_converter_speed`, `current_gear`, `mission_oil_temp`, `wheel_velo_frontleft`, `converter_clutch`, `gear_choice`, `logitude_acceleration`, `brake_switch`, `road_slope`, `latitude_acceleration`, `steering_wheel_acceleration`, `steering_wheel_angle`.

### Tempos

Duração de cada tarefa registrada pelo Airflow. Esses tempos incluem o overhead do orquestrador (iniciar o processo, carregar bibliotecas, registrar o resultado):

| Tarefa | Duração no Airflow |
|---|---|
| `extrair` | 7,53 s |
| `filtro_correlacao` | 1,71 s |
| `filtro_nao_influentes` | 2,43 s |
| `normalizar` | 1,88 s |
| `planejar_blocos` | 1,39 s |
| `janelamento` (4 blocos em paralelo) | 6,72 s · 6,96 s · 6,94 s · 6,81 s |
| `consolidar` | 9,08 s |
| `relatorio_tempos` | 3,44 s |
| **Execução completa** | **55,2 s** |

- **Paralelismo:** os 4 blocos de janelamento começaram com no máximo 2 s de diferença e levaram cerca de 7 s cada. Em sequência, seriam cerca de 27 s.
- **Overhead do orquestrador:** o tempo de processamento propriamente dito (arquivo `All_6_tempos.csv`) é bem menor. Os filtros, por exemplo, levaram cerca de 0,3 s de processamento cada, contra 1,7 a 2,4 s no Airflow. Para um único arquivo pequeno, o custo do orquestrador supera o do processamento; o ganho aparece com mais arquivos, execuções agendadas e tratamento de falhas.

## Problemas comuns

| Sintoma | Causa | Solução |
|---|---|---|
| `env file ... .env not found` | Falta o arquivo `.env` | `Copy-Item .env.example .env` |
| `curl: Failed to connect ... Could not connect to server` | Problema de IPv6 na rede | Use `curl.exe -4 ...` |
| `curl` com erro estranho no PowerShell | No PowerShell, `curl` chama outro comando | Use `curl.exe` |
| Interface reiniciando ou muito lenta | Pouca memória para o Docker | Ajuste o `.wslconfig` (ver Pré-requisitos) |
| Tarefa `extrair` falha com arquivo não encontrado | CSV fora de `data/raw` ou nome diferente | Confira com `dir data\raw`. O nome diferencia maiúsculas de minúsculas |

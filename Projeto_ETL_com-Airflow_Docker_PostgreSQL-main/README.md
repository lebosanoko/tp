# Pipeline ETL Profissional com Airflow, Docker e PostgreSQL — IBGE Data Engineering Portfolio

Este projeto faz parte do meu portfólio de Data Engineering e demonstra a construção de um pipeline ETL moderno utilizando as melhores práticas do mercado.

## Objetivo

Extrair dados públicos da API do IBGE, salvar em arquivos JSON e carregar esses dados em um banco de dados PostgreSQL 17, tudo orquestrado por DAGs do Apache Airflow em ambiente containerizado (Docker/Astronomer).

## Tecnologias Utilizadas

- **Apache Airflow**: Orquestração de pipelines ETL
- **Docker & Docker Compose**: Containerização dos serviços
- **PostgreSQL 17**: Banco de dados relacional para armazenamento dos dados
- **Python (pandas, sqlalchemy, requests)**: Extração, transformação e carga dos dados
- **Astronomer**: Ambiente de desenvolvimento e execução do Airflow

## Como Funciona

1. **Extração**: DAGs do Airflow extraem dados dos endpoints públicos do IBGE (estados e agregados) e salvam em arquivos JSON.
2. **Transformação**: Os dados são tratados e normalizados com pandas.
3. **Carga**: Os dados tratados são carregados em tabelas PostgreSQL usando SQLAlchemy.
4. **Orquestração**: Todo o fluxo é automatizado e monitorado pelo Airflow.

## Como Executar

1. Suba o banco de dados PostgreSQL isolado:

   ```powershell
   docker compose -f postgres.yml up -d
   ```

2. Inicie o ambiente Astronomer (Airflow):

   ```powershell
   astro dev start
   ```

3. Crie a Connection `ibge_postgres` no Airflow UI, apontando para o banco externo (host: host.docker.internal, porta: 5433, user: airflow, senha: airflow, database: airflow).
4. Execute as DAGs `etl_ibge_estados` e `etl_ibge_agregados` pela interface do Airflow.

## Estrutura do Projeto

- `dags/etl_ibge_dag.py`: Código das DAGs e funções ETL
- `include/raw_data/`: Arquivos JSON extraídos da API
- `postgres.yml`: Compose do banco PostgreSQL externo
- `requirements.txt`: Dependências Python

## Diferenciais

- Pipeline 100% automatizado e reprodutível
- Separação entre banco metadata do Airflow e banco de dados do projeto
- Pronto para deploy local ou adaptação para produção

---
> Projeto desenvolvido para fins de portfólio e demonstração de habilidades em Engenharia de Dados.

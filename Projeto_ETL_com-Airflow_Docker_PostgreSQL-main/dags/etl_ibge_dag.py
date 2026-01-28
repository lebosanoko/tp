from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import requests
import json
import os
import pandas as pd
from sqlalchemy import create_engine
from airflow.hooks.base import BaseHook


def extrair_estados_ibge():
    url = "https://servicodados.ibge.gov.br/api/v1/localidades/estados"
    headers = {"User-Agent": "insomnia/11.1.0"}
    response = requests.get(url, headers=headers)
    try:
        data = response.json()
        output_path = r'C:/Users/Administrador/Documents/ETL_PROJETO_PORTFOLIO/include/raw_data/ibge_estados.json'
        os.makedirs(os.path.dirname(output_path), exist_ok=True)
        with open(output_path, 'w', encoding='utf-8') as file:
            json.dump(data, file, indent=2, ensure_ascii=False)
        print(f"Arquivo salvo em: {output_path}")
        print(f"Dados extraídos: {str(data)[:500]}")
    except Exception as e:
        print(f"Erro ao converter resposta para JSON ou salvar arquivo: {e}")
        print(f"Resposta bruta: {response.text[:500]}")


def extrair_agregados_ibge():
    url = "https://servicodados.ibge.gov.br/api/v3/agregados"
    headers = {"User-Agent": "insomnia/11.1.0"}
    response = requests.get(url, headers=headers)
    try:
        data = response.json()
        output_path = r'C:/Users/Administrador/Documents/ETL_PROJETO_PORTFOLIO/include/raw_data/ibge_agregados.json'
        os.makedirs(os.path.dirname(output_path), exist_ok=True)
        with open(output_path, 'w', encoding='utf-8') as file:
            json.dump(data, file, indent=2, ensure_ascii=False)
        print(f"Arquivo salvo em: {output_path}")
        print(f"Dados extraídos: {str(data)[:500]}")
    except Exception as e:
        print(f"Erro ao converter resposta para JSON ou salvar arquivo: {e}")
        print(f"Resposta bruta: {response.text[:500]}")


def carregar_estados_postgres():
    json_path = 'include/raw_data/ibge_estados.json'
    with open(json_path, encoding='utf-8') as f:
        data = json.load(f)
    df = pd.DataFrame(data)
    # Expandir o campo 'regiao' em colunas separadas
    regiao_df = pd.json_normalize(df['regiao'])
    regiao_df.columns = [f"regiao_{col}" for col in regiao_df.columns]
    df = pd.concat([df.drop(columns=['regiao']), regiao_df], axis=1)
    # Usando conexão do Airflow
    conn = BaseHook.get_connection("ibge_postgres")
    engine = create_engine(
        f"postgresql+psycopg2://{conn.login}:{conn.password}@{conn.host}:{conn.port}/{conn.schema}"
    )
    df.to_sql('ibge_estados', engine, if_exists='replace', index=False)
    print('Tabela ibge_estados criada e dados carregados!')


def carregar_agregados_postgres():
    json_path = 'include/raw_data/ibge_agregados.json'
    with open(json_path, encoding='utf-8') as f:
        data = json.load(f)
    df = pd.json_normalize(
        data,
        record_path=['agregados'],
        meta=[['id'], ['nome']],
        meta_prefix='categoria_'
    )
    # Usando conexão do Airflow
    conn = BaseHook.get_connection("ibge_postgres")
    engine = create_engine(
        f"postgresql+psycopg2://{conn.login}:{conn.password}@{conn.host}:{conn.port}/{conn.schema}"
    )
    df.to_sql('ibge_agregados', engine, if_exists='replace', index=False)
    print('Tabela ibge_agregados criada e dados carregados!')


with DAG(
    dag_id='etl_ibge_estados',
    description='ETL para extrair dados dos estados do IBGE',
    start_date=datetime(2024, 1, 1),
    schedule='@once',
    catchup=False,
    tags=['IBGE', 'ETL', 'estados']
) as dag:
    tarefa_extrair_estados = PythonOperator(
        task_id='extrair_estados_ibge',
        python_callable=extrair_estados_ibge,
    )
    tarefa_carregar_estados = PythonOperator(
        task_id='carregar_estados_postgres',
        python_callable=carregar_estados_postgres,
    )
    tarefa_extrair_estados >> tarefa_carregar_estados

with DAG(
    dag_id='etl_ibge_agregados',
    description='ETL para extrair dados agregados do IBGE',
    start_date=datetime(2024, 1, 1),
    schedule='@once',
    catchup=False,
    tags=['IBGE', 'ETL', 'agregados']
) as dag:
    tarefa_extrair_agregados = PythonOperator(
        task_id='extrair_agregados_ibge',
        python_callable=extrair_agregados_ibge,
    )
    tarefa_carregar_agregados = PythonOperator(
        task_id='carregar_agregados_postgres',
        python_callable=carregar_agregados_postgres,
    )
    tarefa_extrair_agregados >> tarefa_carregar_agregados

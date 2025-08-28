
import json
import requests
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from confluent_kafka import Producer


KAFKA_BOOTSTRAP = "kafka:9092"
TOPIC = "kafka.characters"


def extract_characters_from_api():
    """Extrai dados de personagens da API Rick and Morty"""
    print("Extraindo dados da API Rick and Morty")
    base_url = "https://rickandmortyapi.com/api/character"
    response = requests.get(base_url)
    data = response.json()
    print(f"Extraídos {len(data.get('results', []))} personagens")
    return data


def transform_characters_data(raw_data):
    """Transforma os dados da API para extrair apenas campos específicos"""
    transformed_data = []

    if 'results' in raw_data:
        for character in raw_data['results']:
            transformed_character = {
                'name': character.get('name'),
                'gender': character.get('gender'),
                'status': character.get('status'),
                'origin_name': character.get('origin', {}).get('name')
            }
            transformed_data.append(transformed_character)

    print(f"Transformados {len(transformed_data)} personagens")
    return transformed_data


def extract_and_send_to_kafka():
    """Extrai dados da API e envia para Kafka"""
    # Extrai dados da API
    raw_data = extract_characters_from_api()

    # Transforma os dados
    transformed_data = transform_characters_data(raw_data)

    # Envia para Kafka
    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})

    def delivery_report(err, msg):
        if err is not None:
            print(f"Erro: {err}")
        else:
            print(
                f"Mensagem entregue em {msg.topic()} [{msg.partition()}] offset {msg.offset()}")

    producer.produce(TOPIC, json.dumps(transformed_data).encode(
        "utf-8"), callback=delivery_report)
    producer.flush(5)


with DAG(
    dag_id="send_order_to_kafka",
    start_date=datetime(2025, 8, 28),
    schedule=None,
    catchup=False,
    tags=["kafka", "api", "python"],
    max_active_runs=1,
    default_args={
        "owner": "airflow",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
) as dag:

    # Task única que extrai e envia
    extract_and_send_task = PythonOperator(
        task_id="extract_and_send",
        python_callable=extract_and_send_to_kafka
    )

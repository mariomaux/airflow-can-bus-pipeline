# Imagem do projeto: Airflow oficial + o módulo de transformações (src/can_pipeline).
# Não instala bibliotecas extras: pandas e numpy já vêm na imagem oficial,
# com versões compatíveis com o Airflow.
FROM apache/airflow:3.4.0

COPY --chown=airflow:root src/ /opt/airflow/src/
ENV PYTHONPATH=/opt/airflow/src

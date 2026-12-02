# Image Airflow du projet NovaShop : Airflow 3.4.0, dépendances du pipeline, dbt isolé.
# Contexte de construction : le dossier docker/ (voir docker-compose.yml).
FROM apache/airflow:3.4.0-python3.12

ARG AIRFLOW_VERSION=3.4.0
ARG PYTHON_VERSION=3.12

# Autorités racine supplémentaires : un antivirus ou un proxy qui inspecte le HTTPS
# (ex. Norton Web/Mail Shield) re-signe le trafic avec sa propre autorité. Les fichiers
# docker/certs/*.crt rejoignent le magasin du système (voir docker/certs/README.md) ;
# sans fichier .crt, cette étape ne change rien.
USER root
COPY certs/ /usr/local/share/ca-certificates/novashop/
RUN update-ca-certificates
USER airflow
# pip, requests (dbt), le client Slack et Python en général s'appuient sur ce magasin
ENV SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt \
    REQUESTS_CA_BUNDLE=/etc/ssl/certs/ca-certificates.crt \
    PIP_CERT=/etc/ssl/certs/ca-certificates.crt

# Dépendances du pipeline. Le fichier de contraintes officiel fixe des versions
# compatibles avec cette version d'Airflow : rien ne peut casser Airflow lui-même.
COPY airflow/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements.txt \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

# dbt dans son propre environnement virtuel : ses dépendances ne peuvent pas entrer en
# conflit avec celles d'Airflow. Appel : /opt/airflow/dbt-venv/bin/dbt
# (PIP_USER=false : l'image Airflow installe par défaut dans le dossier de l'utilisateur,
#  ce qu'un environnement virtuel refuse.)
RUN python -m venv /opt/airflow/dbt-venv \
 && PIP_USER=false /opt/airflow/dbt-venv/bin/pip install --no-cache-dir \
      "dbt-core==1.12.7" "dbt-postgres==1.11.0"

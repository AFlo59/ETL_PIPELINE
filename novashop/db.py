"""Connexions PostgreSQL à partir des connexions Airflow (novashop_oltp, novashop_olap).

On passe à psycopg les champs de la connexion (hôte, port, compte, mot de passe, base) plutôt
qu'une URI : le hook Postgres renvoie une URI au format SQLAlchemy (postgresql+psycopg://)
que psycopg refuse, et psycopg recopie la chaîne de connexion, mot de passe compris, dans
ses messages d'erreur.
"""
from __future__ import annotations

from typing import Any

import psycopg


def connecter(conn_id: str, **options: Any) -> psycopg.Connection:
    from airflow.sdk import BaseHook  # import local : le reste du package se passe d'Airflow

    c = BaseHook.get_connection(conn_id)
    return psycopg.connect(
        host=c.host, port=c.port or 5432, user=c.login, password=c.password, dbname=c.schema,
        connect_timeout=10, application_name="novashop", **options,
    )

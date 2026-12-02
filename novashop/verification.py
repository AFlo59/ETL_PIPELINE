"""Volumes de la chaîne, de l'OLTP à l'entrepôt : test de bout en bout et contrôles manuels.

    docker compose run --rm airflow-cli python -m novashop.verification      # JSON sur la sortie standard

Une relation absente (ex. marts avant le premier passage de dbt) vaut null.
"""
from __future__ import annotations

import json

from psycopg import sql

from novashop import config
from novashop.db import connecter

OLTP = ("public.categories", "public.produits", "public.clients", "public.ventes")
OLAP = ("raw.clients", "raw.ventes", "snapshots.snap_clients", "snapshots.snap_produits",
        "marts.dim_client", "marts.dim_produit", "marts.dim_categorie", "marts.dim_date", "marts.fct_ventes")


def _compter(conn, relations: tuple[str, ...], prefixe: str) -> dict[str, int | None]:
    volumes = {}
    for nom in relations:
        schema, table = nom.split(".")
        existe = conn.execute("SELECT to_regclass(%s) IS NOT NULL", [nom]).fetchone()[0]
        volumes[f"{prefixe}{nom}"] = conn.execute(
            sql.SQL("SELECT count(*) FROM {}.{}").format(sql.Identifier(schema), sql.Identifier(table))
        ).fetchone()[0] if existe else None
    return volumes


def volumes() -> dict[str, int | None]:
    with connecter(config.CONN_OLTP, autocommit=True) as conn:
        resultat = {k.replace("public.", ""): v for k, v in _compter(conn, OLTP, "oltp.").items()}
    with connecter(config.CONN_OLAP, autocommit=True) as conn:
        resultat.update(_compter(conn, OLAP, ""))
        if resultat.get("marts.dim_client") is not None:
            resultat["versions_courantes_clients"] = conn.execute(
                "SELECT count(*) FROM marts.dim_client WHERE est_courant").fetchone()[0]
    return resultat


if __name__ == "__main__":
    print(json.dumps(volumes()))

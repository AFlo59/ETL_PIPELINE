"""Tâches Airflow du DAG novashop_maintenance, chacune journalisée dans etl_log.csv (brief §7)."""
from __future__ import annotations

from airflow.sdk import get_current_context

from novashop import config, maintenance, rgpd
from novashop.db import connecter
from novashop.etl2 import dbt_runner
from novashop.journal import VERROU, etape_journalisee, maintenant

DOCUMENTATION_DBT = config.RACINE / "dbt" / "novashop" / "documentation" / "index.html"
DOSSIERS_SUIVIS = {"backups/": config.RACINE / "backups", "rejects/": config.REJETS,
                   "logs_etl/": config.JOURNAL.parent}


class EchecDocumentation(Exception):
    """dbt docs generate a échoué."""


def _contexte() -> tuple[str, str]:
    ti = get_current_context()["ti"]
    return ti.dag_id, ti.task_id


def conservation_rgpd() -> int:
    """Anonymise les clients sans achat ni mise à jour depuis 3 ans (durée de conservation)."""
    pipeline, etape = _contexte()
    with etape_journalisee(config.JOURNAL, pipeline, etape, "oltp.public.clients", "oltp + olap + rejects/") as ligne:
        with connecter(config.CONN_OLTP, autocommit=True) as oltp, connecter(config.CONN_OLAP, autocommit=True) as olap:
            candidats = rgpd.candidats_conservation(oltp)
            reference = f"conservation {rgpd.CONSERVATION_ANS} ans ({maintenant():%Y-%m-%d})"
            for client_id in candidats:
                rgpd.anonymiser(oltp, olap, client_id, reference, motif="conservation")
        ligne.lignes_traitees = len(candidats)
        ligne.message = (f"{len(candidats)} client(s) sans activité depuis {rgpd.CONSERVATION_ANS} ans anonymisé(s)"
                         if candidats else f"aucun client sans activité depuis {rgpd.CONSERVATION_ANS} ans")
    return len(candidats)


def vacuum(conn_id: str) -> None:
    """VACUUM (ANALYZE) de toute la base : place libérée et statistiques à jour pour le planificateur."""
    pipeline, etape = _contexte()
    with etape_journalisee(config.JOURNAL, pipeline, etape, conn_id.replace("novashop_", "base "), "(statistiques)") as ligne:
        with connecter(conn_id, autocommit=True) as conn:      # VACUUM refuse de tourner dans une transaction
            conn.execute("VACUUM (ANALYZE)")
            ligne.lignes_traitees = conn.execute("SELECT count(*) FROM pg_stat_user_tables").fetchone()[0]
        ligne.message = f"VACUUM (ANALYZE) de la base : {ligne.lignes_traitees} table(s)"


def purger_rejets() -> int:
    pipeline, etape = _contexte()
    with etape_journalisee(config.JOURNAL, pipeline, etape, "rejects/", "(suppression)") as ligne:
        supprimes, conserves = maintenance.purger_rejets(config.REJETS)
        ligne.lignes_traitees = supprimes
        ligne.message = (f"{supprimes} fichier(s) de rejets de plus de {maintenance.RETENTION_REJETS_JOURS} jours "
                         f"supprimé(s), {conserves} conservé(s)")
    return supprimes


def archiver_journal() -> int:
    pipeline, etape = _contexte()
    with etape_journalisee(config.JOURNAL, pipeline, etape, "logs_etl/etl_log.csv", "logs_etl/archives/") as ligne:
        archivees, gardees = maintenance.archiver_journal(config.JOURNAL, VERROU)
        ligne.lignes_traitees = archivees
        ligne.message = (f"{archivees} ligne(s) de plus de {maintenance.RETENTION_JOURNAL_JOURS} jours archivée(s), "
                         f"{gardees} gardée(s)")
    return archivees


def documenter_dbt() -> int:
    """Documentation de l'entrepôt (tables, colonnes, tests, lignage) en un seul fichier HTML."""
    pipeline, etape = _contexte()
    cible = DOCUMENTATION_DBT.relative_to(config.RACINE).as_posix()
    with etape_journalisee(config.JOURNAL, pipeline, etape, "dbt/novashop", cible) as ligne:
        execution = dbt_runner.executer(["docs", "generate", "--static"])
        print(execution.sortie[-3000:])
        page = execution.dossier / "target" / "static_index.html"
        if not execution.reussie or not page.is_file():
            raise EchecDocumentation("dbt docs generate : " + " ".join(execution.sortie.split()[-30:]))
        taille = maintenance.copier_documentation(page, DOCUMENTATION_DBT)
        ligne.lignes_traitees = 1
        ligne.message = f"documentation écrite ({taille // 1024} Ko)"
    return taille


def mesurer_capacite() -> dict[str, int]:
    """Taille des deux bases et des dossiers de travail, dans ops.capacite."""
    pipeline, etape = _contexte()
    with etape_journalisee(config.JOURNAL, pipeline, etape, "bases et dossiers", "olap.ops.capacite") as ligne:
        tailles = {nom: maintenance.taille_dossier(dossier) for nom, dossier in DOSSIERS_SUIVIS.items()}
        with connecter(config.CONN_OLAP, autocommit=True) as conn:
            for base in ("oltp", "olap"):
                tailles[f"base {base}"] = conn.execute("SELECT pg_database_size(%s)", [base]).fetchone()[0]
            instant = maintenant()
            with conn.cursor() as curseur:
                curseur.executemany("INSERT INTO ops.capacite (mesure_at, objet, taille_octets) VALUES (%s, %s, %s)",
                                    [(instant, objet, taille) for objet, taille in tailles.items()])
        ligne.lignes_traitees = len(tailles)
        ligne.message = ", ".join(f"{objet} {taille / 1048576:.1f} Mo" for objet, taille in tailles.items())
    return tailles

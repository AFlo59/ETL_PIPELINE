"""Tâches Airflow de l'ETL 1 : la fine couche entre le contexte Airflow et le code métier.

Chaque tâche écrit sa ligne dans le journal (brief §7) avec etape_journalisee. Une étape sans
objet lève EtapeIgnoree, convertie ici en AirflowSkipException : la tâche apparaît « skipped »
dans Airflow et « skip » dans le journal.
"""
from __future__ import annotations

from datetime import datetime
from pathlib import Path

from airflow.sdk import get_current_context
from airflow.sdk.exceptions import AirflowSkipException

from novashop import config, lots, rgpd
from novashop.db import connecter
from novashop.etl1 import chargement, lecture, regles
from novashop.etl1.rejets import ecrire_rejets
from novashop.journal import EtapeIgnoree, etape_journalisee, maintenant, resume_erreur


def _contexte() -> tuple[str, str, str]:
    """(pipeline, étape, exécution) = (dag_id, task_id, run_id), lus dans le contexte Airflow."""
    ti = get_current_context()["ti"]
    return ti.dag_id, ti.task_id, ti.run_id


def _relatif(chemin: Path) -> str:
    """Chemin tel qu'il figure dans le journal, par exemple sources/lot2/clients.csv."""
    return chemin.relative_to(config.RACINE).as_posix()


def detecter_lot(lot_force: str | None) -> str | None:
    """Choisit le lot à traiter et l'inscrit « en_cours » dans ops.lots.

    Renvoie None s'il n'y a aucun lot prêt : le DAG saute alors toutes les étapes suivantes."""
    pipeline, etape, run_id = _contexte()
    try:
        with etape_journalisee(config.JOURNAL, pipeline, etape, "sources/", "olap.ops.lots") as ligne:
            with connecter(config.CONN_OLAP) as conn:
                if lot_force:
                    dossier = config.SOURCES / lot_force
                    if not dossier.is_dir():
                        raise FileNotFoundError(f"lot {lot_force!r} introuvable dans sources/")
                    temoin = dossier / config.TEMOIN_LOT
                    arrivee = (datetime.fromtimestamp(temoin.stat().st_mtime, config.FUSEAU)
                               if temoin.is_file() else maintenant())
                    lot, origine = lot_force, "imposé par le paramètre lot"
                else:
                    choix = lots.choisir_lot(lots.lots_prets(config.SOURCES), lots.statuts(conn))
                    if choix is None:
                        raise EtapeIgnoree("aucun lot prêt dans sources/")
                    (lot, arrivee), origine = choix, "prochain lot prêt"
                lots.ouvrir(conn, lot, arrivee, run_id)
            ligne.message = f"lot {lot} ({origine})"
        return lot
    except EtapeIgnoree:
        return None


def valider_fichiers(lot: str) -> None:
    """Contrôle le format de chaque fichier du lot avant tout chargement (une ligne de journal par fichier)."""
    pipeline, etape, _ = _contexte()
    problemes = []
    for fichier in lecture.FICHIERS_OBLIGATOIRES + lecture.FICHIERS_OPTIONNELS:
        chemin = config.SOURCES / lot / f"{fichier}.csv"
        try:
            with etape_journalisee(config.JOURNAL, pipeline, etape, _relatif(chemin), "(contrôle du format)") as ligne:
                if not chemin.is_file():
                    if fichier in lecture.FICHIERS_OPTIONNELS:
                        raise EtapeIgnoree(f"{fichier}.csv absent (fichier optionnel)")
                    raise lecture.FormatInvalide(f"{fichier}.csv absent (fichier obligatoire)")
                df = lecture.lire_csv(chemin, fichier)
                ignorees = df.attrs["colonnes_ignorees"]
                ligne.lignes_traitees = len(df)
                ligne.message = f"{len(df)} lignes, en-tête conforme" + (
                    f" ; colonnes ignorées : {', '.join(ignorees)}" if ignorees else "")
        except EtapeIgnoree:
            continue
        except lecture.FormatInvalide as exc:
            problemes.append(str(exc))              # message déjà explicite (et sans donnée)
        except Exception as exc:
            problemes.append(resume_erreur(exc))
    if problemes:
        raise lecture.FormatInvalide(" | ".join(problemes))


def charger(fichier: str, lot: str) -> dict[str, int]:
    """Lit, contrôle et charge un fichier du lot dans oltp.public.<fichier>, rejets à part."""
    pipeline, etape, _ = _contexte()
    chemin = config.SOURCES / lot / f"{fichier}.csv"
    date_traitement = maintenant()          # une seule valeur pour tout le fichier (brief §4)
    try:
        with etape_journalisee(config.JOURNAL, pipeline, etape, _relatif(chemin),
                               f"oltp.public.{fichier}", date_traitement) as ligne:
            if not chemin.is_file():
                if fichier in lecture.FICHIERS_OPTIONNELS:
                    raise EtapeIgnoree(f"{fichier}.csv absent (présent à partir du lot 2)")
                raise lecture.FormatInvalide(f"{fichier}.csv absent")
            brut = lecture.lire_csv(chemin, fichier)
            with connecter(config.CONN_OLTP, autocommit=True) as conn:
                resultat = regles.transformer(fichier, brut, **chargement.references(conn, fichier))
                if len(resultat.valides) + len(resultat.rejets) != len(brut):
                    raise RuntimeError("lignes perdues : valides + rejetées ≠ lues")
                anonymises = 0
                if fichier == "clients":         # RGPD : un client effacé ne revient pas par un lot
                    effaces = rgpd.clients_effaces(conn)
                    resultat.valides, anonymises = rgpd.anonymiser_lignes(resultat.valides, effaces)
                    resultat.rejets, _ = rgpd.anonymiser_lignes(resultat.rejets, effaces, texte=True)
                bilan = chargement.charger(conn, fichier, resultat.valides, date_traitement)
            fichier_rejets = ecrire_rejets(resultat.rejets, lot, fichier, date_traitement)
            ligne.lignes_traitees = len(resultat.valides)
            ligne.lignes_rejetees = len(resultat.rejets)
            ligne.message = (bilan.message(fichier)
                             + (f" ; {anonymises} client(s) effacé(s) anonymisé(s) (RGPD)" if anonymises else "")
                             + (f" ; rejets dans {fichier_rejets}" if fichier_rejets else ""))
    except EtapeIgnoree as exc:
        raise AirflowSkipException(str(exc)) from exc
    return {"lues": len(brut), "rejetees": len(resultat.rejets), **vars(bilan)}


def _cloturer(lot: str, statut: str, message: str) -> None:
    pipeline, etape, _ = _contexte()
    with etape_journalisee(config.JOURNAL, pipeline, etape, f"sources/{lot}/", "olap.ops.lots") as ligne:
        with connecter(config.CONN_OLAP) as conn:
            lots.cloturer(conn, lot, statut)
        ligne.message = message


def cloturer_lot(lot: str) -> None:
    _cloturer(lot, "ok", f"lot {lot} terminé")


def signaler_echec_lot(lot: str) -> None:
    _cloturer(lot, "erreur", f"lot {lot} en erreur : il sera repris au prochain run")

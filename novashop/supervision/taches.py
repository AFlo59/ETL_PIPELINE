"""Tâches Airflow de la supervision et de l'acquittement des incidents, journalisées (brief §7)."""
from __future__ import annotations

from airflow.sdk import get_current_context

from novashop import config
from novashop.alertes import enregistrer_incident, envoyer_slack
from novashop.db import connecter
from novashop.journal import VERROU, etape_journalisee, maintenant
from novashop.supervision import sli

SOURCES = {   # nom du journal → (fichier, verrou partagé avec ses écrivains)
    "etl_log": (config.JOURNAL, VERROU),            # écrit par les tâches de ce conteneur
    "backup_log": (config.JOURNAL_SAUVEGARDES, None),   # écrit par le conteneur backup
}


class IncidentIntrouvable(Exception):
    """Numéro d'incident inconnu."""


def _contexte() -> tuple[str, str, str]:
    ti = get_current_context()["ti"]
    return ti.dag_id, ti.task_id, ti.run_id


def ingerer(journal: str) -> int:
    """Recharge ops.<journal> à partir du fichier CSV (une ligne de journal)."""
    pipeline, etape, _ = _contexte()
    fichier, verrou = SOURCES[journal]
    table, colonnes = sli.JOURNAUX[journal]
    relatif = fichier.relative_to(config.RACINE).as_posix()
    with etape_journalisee(config.JOURNAL, pipeline, etape, relatif, f"olap.{table}") as ligne:
        donnees = sli.lire_journal(fichier, verrou)
        with connecter(config.CONN_OLAP, autocommit=True) as conn:
            ligne.lignes_traitees = sli.recharger_table(conn, table, colonnes, donnees)
        ligne.message = "table rechargée" if donnees else "fichier absent ou vide : table vidée"
    return ligne.lignes_traitees


def verifier_slo() -> dict[str, list[str]]:
    """Mesure les indicateurs, les historise, et alerte pour chaque objectif qui passe au rouge."""
    pipeline, etape, run_id = _contexte()
    with etape_journalisee(config.JOURNAL, pipeline, etape, "olap.ops.v_sli", "olap.ops.slo_historique") as ligne:
        with connecter(config.CONN_OLAP, autocommit=True) as conn:
            precedents = sli.etats_precedents(conn)
            mesures = sli.mesurer(conn)
            sli.enregistrer(conn, mesures, maintenant())
        for mesure in mesures:
            print(("OK      " if mesure["respecte"] else "DÉPASSÉ ") + sli.resume_mesure(mesure))
        nouveaux = sli.nouveaux_depassements(precedents, mesures)
        for mesure in nouveaux:
            incident_id = enregistrer_incident("slo", pipeline, f"slo {mesure['code']}", run_id,
                                               sli.resume_mesure(mesure))
            envoyer_slack(sli.message_depassement(mesure, incident_id))
        rouges = [m["code"] for m in mesures if not m["respecte"]]
        ligne.lignes_traitees = len(mesures)
        ligne.message = (f"{len(mesures) - len(rouges)}/{len(mesures)} objectifs tenus"
                         + (f" ; non tenus : {', '.join(rouges)}" if rouges else "")
                         + (f" ; {len(nouveaux)} nouvelle(s) alerte(s)" if nouveaux else ""))
    return {"non_tenus": rouges, "nouvelles_alertes": [m["code"] for m in nouveaux],
            "retablis": [m["code"] for m in sli.retablis(precedents, mesures)]}


def acquitter(incident_id: int, par: str, commentaire: str | None) -> str:
    """Enregistre la prise en charge d'un incident : c'est ce qui mesure le délai de réaction."""
    pipeline, etape, _ = _contexte()
    with etape_journalisee(config.JOURNAL, pipeline, etape, f"incident {incident_id}", "olap.ops.incidents") as ligne:
        with connecter(config.CONN_OLAP, autocommit=True) as conn:
            pris = conn.execute(
                """UPDATE ops.incidents
                      SET prise_en_charge_at = now(), pris_en_charge_par = %s, commentaire = %s
                    WHERE incident_id = %s AND prise_en_charge_at IS NULL
                RETURNING pipeline, etape,
                          round(extract(epoch FROM ops.duree_ouvree(alerte_at, now())) / 3600.0, 2)""",
                [par.strip(), commentaire, incident_id],
            ).fetchone()
            if pris is None:
                existant = conn.execute(
                    "SELECT prise_en_charge_at, pris_en_charge_par FROM ops.incidents WHERE incident_id = %s",
                    [incident_id]).fetchone()
                if existant is None:
                    raise IncidentIntrouvable(f"incident n° {incident_id} inconnu")
                # déjà acquitté (double clic, deux personnes) : rien à faire, ce n'est pas une erreur
                ligne.statut = "skip"
                ligne.message = (f"incident n° {incident_id} déjà pris en charge le "
                                 f"{existant[0]:%d/%m à %H:%M} par {existant[1]} : inchangé")
                print(ligne.message)
                return ligne.message
        ligne.lignes_traitees = 1
        ligne.message = f"incident n° {incident_id} ({pris[0]} / {pris[1]}) pris en charge après {pris[2]} h ouvrées"
    print(ligne.message)
    return ligne.message

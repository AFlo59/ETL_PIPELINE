"""ETL 1 : des fichiers CSV d'un lot vers la base de production (OLTP).

lecture     lecture des CSV, tout en texte, avec contrôle de l'en-tête
regles      règles du brief §4 : lignes valides et rejets motivés (fonctions pures)
chargement  COPY puis upsert conditionnel ; ventes en insertion seule
rejets      écriture des lignes rejetées avec leur motif
taches      couche Airflow : contexte, journal, enchaînement
"""

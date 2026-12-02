"""ETL 2 : de la base de production (OLTP) vers l'entrepôt (OLAP).

copie       OLTP → olap.raw, par COPY binaire en flux (Python : dbt ne lit pas une autre base)
dbt_runner  lancement de dbt (snapshots, dimensions, faits, tests) avec les identifiants Airflow
"""

"""Code métier du pipeline NovaShop, indépendant d'Airflow et testable avec pytest.

Les sous-paquets arrivent au fil des étapes : etl1 (CSV → OLTP), puis etl2 (OLTP → OLAP).
"""

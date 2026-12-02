# Autorités racine supplémentaires

Les fichiers `*.crt` (format PEM) de ce dossier sont ajoutés au magasin de certificats des images du projet lors de leur construction.

**À quoi ça sert.** Certains antivirus, comme Norton Web/Mail Shield, et certains proxys d'entreprise inspectent le trafic HTTPS : ils le déchiffrent puis le re-signent avec leur propre autorité racine. Windows fait confiance à cette autorité, mais pas les conteneurs Linux. Dans ce cas, `pip install` (construction de l'image), `dbt deps` et les alertes Slack échouent avec `CERTIFICATE_VERIFY_FAILED`.

**Sur un poste concerné (Windows) :**

```powershell
powershell -ExecutionPolicy Bypass -File scripts\exporter_ca_windows.ps1
docker compose build
```

Les fichiers `*.crt` sont propres à chaque poste : ils ne sont pas versionnés. Sans inspection HTTPS, ce dossier reste vide et la construction n'en tient pas compte.

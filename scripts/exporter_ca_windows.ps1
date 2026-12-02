<#
.SYNOPSIS
  Exporte l'autorite racine d'une inspection HTTPS (antivirus, proxy d'entreprise)
  pour que les conteneurs Linux du projet lui fassent confiance.

.DESCRIPTION
  Certains antivirus (ex. Norton Web/Mail Shield) ou proxys d'entreprise dechiffrent le
  trafic HTTPS et le re-signent avec leur propre autorite racine. Windows lui fait
  confiance, pas les conteneurs Linux : pip, dbt deps ou les alertes Slack echouent
  alors avec CERTIFICATE_VERIFY_FAILED.
  Ce script se connecte a quelques sites, recupere l'autorite racine que Windows utilise
  pour les valider et l'ecrit au format PEM dans docker\certs\. Les images du projet
  l'ajoutent a leur magasin de certificats lors de la construction.
  Sans inspection, les racines exportees sont des autorites publiques deja connues de
  Linux : les ajouter ne change rien.
  Le fichier est propre au poste : il n'est pas versionne (.gitignore).

.EXAMPLE
  powershell -ExecutionPolicy Bypass -File scripts\exporter_ca_windows.ps1
  docker compose build
#>
param([string[]]$Hotes = @("pypi.org", "raw.githubusercontent.com", "hooks.slack.com"))

$ErrorActionPreference = "Stop"
$dossier = Join-Path (Split-Path -Parent $PSScriptRoot) "docker\certs"
New-Item -ItemType Directory -Force -Path $dossier | Out-Null

$racines = @{}
foreach ($hote in $Hotes) {
    $tcp = New-Object System.Net.Sockets.TcpClient($hote, 443)
    try {
        $flux = New-Object System.Net.Security.SslStream($tcp.GetStream(), $false, { $true })
        $flux.AuthenticateAsClient($hote)
        $feuille = New-Object System.Security.Cryptography.X509Certificates.X509Certificate2($flux.RemoteCertificate)
        $chaine = New-Object System.Security.Cryptography.X509Certificates.X509Chain
        [void]$chaine.Build($feuille)
        $racine = $chaine.ChainElements[$chaine.ChainElements.Count - 1].Certificate
        $racines[$racine.Thumbprint] = $racine
        Write-Host ("{0,-28} autorite racine : {1}" -f $hote, $racine.GetNameInfo("SimpleName", $false))
    }
    finally {
        $tcp.Close()
    }
}

foreach ($racine in $racines.Values) {
    $nom = ($racine.GetNameInfo("SimpleName", $false) -replace '[^A-Za-z0-9]+', '_').Trim('_')
    $base64 = [Convert]::ToBase64String($racine.RawData, "InsertLineBreaks") -replace "`r`n", "`n"
    $pem = "-----BEGIN CERTIFICATE-----`n$base64`n-----END CERTIFICATE-----`n"
    $chemin = Join-Path $dossier "$nom.crt"
    [System.IO.File]::WriteAllText($chemin, $pem, (New-Object System.Text.UTF8Encoding($false)))
    Write-Host "Exporte : docker\certs\$nom.crt"
}
Write-Host "Reconstruire ensuite les images : docker compose build"

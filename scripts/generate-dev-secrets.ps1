$ErrorActionPreference = "Stop"

$root = Split-Path -Parent $PSScriptRoot
$envPath = Join-Path $root ".env"
$examplePath = Join-Path $root ".env.example"

if (Test-Path $envPath) {
    throw ".env existe déjà; aucun fichier n'a été modifié."
}

function New-RandomBytes([int]$count) {
    $bytes = New-Object byte[] $count
    $generator = [Security.Cryptography.RandomNumberGenerator]::Create()
    try {
        $generator.GetBytes($bytes)
    }
    finally {
        $generator.Dispose()
    }
    return $bytes
}

function ConvertTo-Hex([byte[]]$bytes) {
    return [BitConverter]::ToString($bytes).Replace("-", "").ToLowerInvariant()
}

$values = [ordered]@{
    POSTGRES_PASSWORD = ConvertTo-Hex (New-RandomBytes 32)
    NIFI_PASSWORD = ConvertTo-Hex (New-RandomBytes 24)
    AIRFLOW_FERNET_KEY = [Convert]::ToBase64String((New-RandomBytes 32)).Replace("+", "-").Replace("/", "_")
    AIRFLOW_SECRET_KEY = ConvertTo-Hex (New-RandomBytes 32)
    AIRFLOW_ADMIN_PASSWORD = ConvertTo-Hex (New-RandomBytes 24)
    SUPERSET_SECRET_KEY = ConvertTo-Hex (New-RandomBytes 32)
    GRAFANA_PASSWORD = ConvertTo-Hex (New-RandomBytes 24)
    PSEUDO_SALT = ConvertTo-Hex (New-RandomBytes 32)
}

$contents = Get-Content $examplePath -Raw
foreach ($name in $values.Keys) {
    $contents = $contents.Replace("$name=", "$name=$($values[$name])")
}
[IO.File]::WriteAllText($envPath, $contents, [Text.UTF8Encoding]::new($false))
Write-Output "Created .env with generated secrets. Keep it local."
# lab.ps1 - Lanzador rapido de contenedores Docker en los PCs Windows del laboratorio
# Uso rapido:
#   powershell -ExecutionPolicy Bypass -File .\scripts\lab.ps1 config <IP_CENTRAL> <IP_KAFKA> [OPENWEATHER_KEY]
#   .\scripts\lab.ps1 pull
#   .\scripts\lab.ps1 monitor 1 Alicante
#   .\scripts\lab.ps1 engine 1
#   .\scripts\lab.ps1 fo 1
#   .\scripts\lab.ps1 w

param(
    [Parameter(Position = 0)]
    [string]$Action = "help",
    [Parameter(Position = 1)]
    [string]$Arg1 = "",
    [Parameter(Position = 2)]
    [string]$Arg2 = "",
    [Parameter(Position = 3)]
    [string]$Arg3 = "",
    [Parameter(ValueFromRemainingArguments = $true)]
    [string[]]$ExtraArgs
)

$ErrorActionPreference = "Stop"
$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$EnvFile = Join-Path $PSScriptRoot ".env.lab"

function Load-LabEnv {
    if (Test-Path $EnvFile) {
        Get-Content $EnvFile | ForEach-Object {
            $line = $_.Trim()
            if (-not $line -or $line.StartsWith("#")) { return }
            $parts = $line.Split("=", 2)
            if ($parts.Count -eq 2) {
                $k = $parts[0].Trim()
                $v = $parts[1].Trim()
                if (-not [Environment]::GetEnvironmentVariable($k)) {
                    [Environment]::SetEnvironmentVariable($k, $v, "Process")
                }
            }
        }
    }
}

function Require-Var($Name) {
    $val = [Environment]::GetEnvironmentVariable($Name)
    if (-not $val) {
        Write-Host "[ERROR] Falta $Name. Ejecuta primero:" -ForegroundColor Red
        Write-Host "  .\scripts\lab.ps1 config <IP_CENTRAL> <IP_KAFKA> [OPENWEATHER_API_KEY]"
        exit 1
    }
    return $val
}

function Show-Help {
    Write-Host @"
Uso de scripts\lab.ps1 (Docker en laboratorio Windows):
  .\scripts\lab.ps1 config <IP_CENTRAL> <IP_KAFKA> [OPENWEATHER_KEY]  Guarda las IPs en scripts\.env.lab
  .\scripts\lab.ps1 pull                                              Actualiza imagenes ws, fo y w de Docker Hub
  .\scripts\lab.ps1 monitor <N> <Ciudad>                              Lanza monitor<N> (WS-0<N>, puerto 6000+N-1)
  .\scripts\lab.ps1 engine <N>                                        Lanza engine<N> conectado a monitor<N>
  .\scripts\lab.ps1 fo <N> [args extra de WM_FO]                      Lanza operario fo<N> (FO-0<N>)
  .\scripts\lab.ps1 w [args extra de WM_W]                            Lanza oficina meteorologica WM_W

Ejemplos:
  .\scripts\lab.ps1 config 16.170.220.115 13.53.35.88 TU_OPENWEATHER_KEY
  .\scripts\lab.ps1 monitor 1 Alicante
  .\scripts\lab.ps1 engine 1
  .\scripts\lab.ps1 fo 1
  .\scripts\lab.ps1 w
"@
}

if ($Action -eq "config") {
    if (-not $Arg1 -or -not $Arg2) {
        Write-Host "Uso: .\scripts\lab.ps1 config <IP_CENTRAL> <IP_KAFKA> [OPENWEATHER_API_KEY]"
        exit 1
    }
    $lines = @(
        "IP_CENTRAL=$Arg1",
        "IP_KAFKA=$Arg2"
    )
    if ($Arg3) { $lines += "OPENWEATHER_API_KEY=$Arg3" }
    Set-Content -Path $EnvFile -Value $lines -Encoding UTF8
    Write-Host "[OK] Configuracion guardada en $EnvFile"
    exit 0
}

Load-LabEnv

switch ($Action.ToLower()) {
    "pull" {
        foreach ($tag in @("ws", "fo", "w")) {
            Write-Host ">> docker pull pablodlc/practica-aws:$tag"
            docker pull "pablodlc/practica-aws:$tag"
        }
    }

    "monitor" {
        if (-not $Arg1 -or -not $Arg2) {
            Write-Host "Uso: .\scripts\lab.ps1 monitor <N> <Ciudad>   (ej: .\scripts\lab.ps1 monitor 1 Alicante)"
            exit 1
        }
        $n = [int]$Arg1
        $ipCentral = Require-Var "IP_CENTRAL"
        $port = 6000 + $n - 1
        $wsId = ("WS-{0:D2}" -f $n)
        $name = "monitor$n"
        $certHost = Join-Path $RepoRoot "certs\server.crt"
        $tokensHost = Join-Path $RepoRoot "tokens"

        if (-not (Test-Path $certHost)) {
            Write-Host "[ERROR] No se encuentra $certHost. Copia server.crt de Central-WM a certs\server.crt" -ForegroundColor Red
            exit 1
        }
        New-Item -ItemType Directory -Force -Path $tokensHost | Out-Null
        docker network create wm 2>$null | Out-Null

        $cmd = @(
            "run", "-it", "--rm", "--name", $name, "--network", "wm",
            "-v", "${certHost}:/certs/server.crt:ro",
            "-v", "${tokensHost}:/tokens",
            "pablodlc/practica-aws:ws",
            "python", "WM_WS_M.py", "$port", "5050", $ipCentral, $wsId, $Arg2,
            "--registry", "https://${ipCentral}:5001",
            "--cert", "/certs/server.crt",
            "--token-dir", "/tokens"
        )
        if ($ExtraArgs) { $cmd += $ExtraArgs }
        Write-Host ">> docker $($cmd -join ' ')"
        & docker @cmd
    }

    "engine" {
        if (-not $Arg1) {
            Write-Host "Uso: .\scripts\lab.ps1 engine <N>   (ej: .\scripts\lab.ps1 engine 1)"
            exit 1
        }
        $n = [int]$Arg1
        $ipKafka = Require-Var "IP_KAFKA"
        $port = 6000 + $n - 1
        $name = "engine$n"
        $monHost = "monitor${n}:${port}"
        docker network create wm 2>$null | Out-Null

        $cmd = @(
            "run", "-it", "--rm", "--name", $name, "--network", "wm",
            "pablodlc/practica-aws:ws",
            "python", "WM_WS_E.py", "${ipKafka}:9092", $monHost
        )
        if ($ExtraArgs) { $cmd += $ExtraArgs }
        Write-Host ">> docker $($cmd -join ' ')"
        & docker @cmd
    }

    "fo" {
        $n = if ($Arg1) { [int]$Arg1 } else { 1 }
        $ipKafka = Require-Var "IP_KAFKA"
        $foId = ("FO-{0:D2}" -f $n)
        $name = "fo$n"

        $cmd = @(
            "run", "-it", "--rm", "--name", $name,
            "pablodlc/practica-aws:fo",
            "python", "WM_FO.py", "${ipKafka}:9092", $foId
        )
        if ($Arg2) { $cmd += $Arg2 }
        if ($Arg3) { $cmd += $Arg3 }
        if ($ExtraArgs) { $cmd += $ExtraArgs }
        Write-Host ">> docker $($cmd -join ' ')"
        & docker @cmd
    }

    "w" {
        $ipCentral = Require-Var "IP_CENTRAL"
        $apiKey = Require-Var "OPENWEATHER_API_KEY"

        $cmd = @(
            "run", "-it", "--rm", "--name", "wm_w",
            "-e", "OPENWEATHER_API_KEY=$apiKey",
            "pablodlc/practica-aws:w",
            "python", "WM_W.py", "http://${ipCentral}:5000"
        )
        if ($Arg1) { $cmd += $Arg1 }
        if ($Arg2) { $cmd += $Arg2 }
        if ($Arg3) { $cmd += $Arg3 }
        if ($ExtraArgs) { $cmd += $ExtraArgs }
        Write-Host ">> docker run -it --rm --name wm_w -e OPENWEATHER_API_KEY=*** pablodlc/practica-aws:w python WM_W.py http://${ipCentral}:5000"
        & docker @cmd
    }

    default {
        Show-Help
    }
}

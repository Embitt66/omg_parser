param(
    [ValidateSet('Start','Stop','Status','Check','Chats','Once')]
    [string]$Action = 'Status'
)
$ErrorActionPreference = 'Stop'
$deliveryState = Join-Path $PSScriptRoot 'state'
New-Item -ItemType Directory -Force $deliveryState | Out-Null
$pidFile = Join-Path $deliveryState 'delivery.pid'
$pythonCandidates = @(
    (Join-Path $PSScriptRoot 'venv/Scripts/python.exe'),
    (Join-Path $env:LOCALAPPDATA 'Programs/Python/Python311/python.exe'),
    (Join-Path $env:LOCALAPPDATA 'Programs/Python/Python313/python.exe'),
    (Join-Path $env:USERPROFILE 'AppData/Local/Programs/Python/Python311/python.exe'),
    (Join-Path $env:USERPROFILE 'AppData/Local/Programs/Python/Python313/python.exe')
)
$pythonExecutable = $pythonCandidates | Where-Object { Test-Path -LiteralPath $_ } | Select-Object -First 1
if (!$pythonExecutable) { throw 'Python 3.10+ required. Update pythonCandidates in run-delivery.ps1.' }
$workerScript = Join-Path $PSScriptRoot 'deliver.py'
$env:PYTHONIOENCODING = 'utf-8'
function Get-DeliveryProcess {
    if (!(Test-Path -LiteralPath $pidFile)) { return $null }
    $deliveryProcessId = [int](Get-Content -LiteralPath $pidFile)
    $candidate = Get-CimInstance Win32_Process -Filter "ProcessId=$deliveryProcessId"
    if ($candidate -and $candidate.CommandLine -like "*$workerScript*--follow*") { return $candidate }
    return $null
}
switch ($Action) {
    'Start' {
        if (Get-DeliveryProcess) { Write-Host 'Already running'; break }
        $workerProcess = Start-Process -FilePath $pythonExecutable -ArgumentList @('-u', ('"' + $workerScript + '"'), '--follow') -WindowStyle Hidden -PassThru -RedirectStandardOutput (Join-Path $deliveryState 'delivery.log') -RedirectStandardError (Join-Path $deliveryState 'delivery.err')
        Set-Content -LiteralPath $pidFile -Value $workerProcess.Id
        Start-Sleep -Seconds 1
        if ($workerProcess.HasExited) { throw 'Worker exited. See state/delivery.err' }
        Write-Host 'Delivery worker started'
    }
    'Stop' {
        $workerProcess = Get-DeliveryProcess
        if ($workerProcess) {
            $workerChildren = Get-CimInstance Win32_Process -Filter "ParentProcessId=$($workerProcess.ProcessId)" |
                Where-Object { $_.Name -match '^python(w)?\.exe$' -and $_.CommandLine -like "*$workerScript*--follow*" }
            foreach ($workerChild in $workerChildren) {
                Stop-Process -Id $workerChild.ProcessId -ErrorAction SilentlyContinue
            }
            Stop-Process -Id $workerProcess.ProcessId -ErrorAction SilentlyContinue
        }
        Write-Host 'Delivery worker stopped'
    }
    'Status' { if (Get-DeliveryProcess) { Write-Host 'Running' } else { Write-Host 'Stopped' } }
    'Check' { & $pythonExecutable $workerScript --check }
    'Chats' { & $pythonExecutable $workerScript --telegram-chats }
    'Once' { & $pythonExecutable $workerScript --once }
}

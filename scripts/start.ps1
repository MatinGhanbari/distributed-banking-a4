$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
function Check-Exit { if ($LASTEXITCODE -ne 0) { throw "Command failed with exit code $LASTEXITCODE" } }
function Invoke-Kube {
    if (Get-Command kubectl -ErrorAction SilentlyContinue) {
        & kubectl --context ds-a4 @args
    } else {
        & minikube -p ds-a4 kubectl -- --context ds-a4 @args
    }
}
& minikube -p ds-a4 status --format '{{.Host}}'
Check-Exit
$context = Invoke-Kube config get-contexts ds-a4 -o name
Check-Exit
if ($context.Trim() -ne 'ds-a4') { throw 'Required context ds-a4 does not exist.' }
& docker build -t ds-a4-app:local .
Check-Exit
& minikube -p ds-a4 image load ds-a4-app:local
Check-Exit
Invoke-Kube apply -k k8s
Check-Exit
foreach ($resource in @('statefulset/postgres','statefulset/kafka')) {
    Invoke-Kube -n ds-a4 rollout status $resource --timeout=300s
    Check-Exit
}
foreach ($job in @('initialize-schema','initialize-topics')) {
    Invoke-Kube -n ds-a4 wait --for=condition=complete "job/$job" --timeout=300s
    Check-Exit
}
foreach ($deployment in @('producer','analytics','fraud')) {
    Invoke-Kube -n ds-a4 rollout restart "deployment/$deployment"
    Check-Exit
    Invoke-Kube -n ds-a4 rollout status "deployment/$deployment" --timeout=300s
    Check-Exit
}
Write-Host 'Ready. Run: python scripts/experiments.py all'

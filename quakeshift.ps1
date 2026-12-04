<#
.SYNOPSIS
  Sets up and starts QuakeShift on a local kind cluster, then opens the console.

.DESCRIPTION
  First run: creates the kind cluster, builds and loads the images, deploys every service,
  and installs the host energy exporter. Later runs only start what is missing.
  Keep the window open while you use QuakeShift. Press Ctrl+C to stop the port-forwards.

.EXAMPLE
  .\quakeshift.ps1            # set up if needed, then open the console
  .\quakeshift.ps1 -Rebuild   # rebuild every image after a code change and redeploy
#>
param(
  [switch]$Rebuild,
  [switch]$NoBrowser
)

# Native tools report failures through exit codes, which every step checks.
$ErrorActionPreference = "Continue"
Set-Location $PSScriptRoot

$Cluster = "quakeshift"
$Ctx = "kind-$Cluster"
$Ns = "quakeshift"
$Python = Join-Path $PSScriptRoot ".venv\Scripts\python.exe"
$Images = [ordered]@{
  "quakeshift-ingestor"          = @("-f", "ingestor/Dockerfile", ".")
  "quakeshift-pickers"           = @("pickers")
  "quakeshift-associator"        = @("associator")
  "quakeshift-results-api"       = @("results_api")
  "quakeshift-carbon-signal"     = @("carbon_signal")
  "quakeshift-carbon-controller" = @("carbon_controller")
  "quakeshift-evaluator"         = @("-f", "evaluator/Dockerfile", ".")
}
$OwnDeployments = "ingestor", "picker-eco", "picker-balanced", "picker-performance", "associator",
                  "results-api", "carbon-signal", "carbon-controller"

function Step($text) { Write-Host "`n==> $text" -ForegroundColor Cyan }
function Ok($text) { Write-Host "    $text" -ForegroundColor Green }

function Invoke-Checked {
  param([string]$Exe, [string[]]$Arguments)
  & $Exe @Arguments
  if ($LASTEXITCODE -ne 0) { throw "Command failed: $Exe $($Arguments -join ' ')" }
}
function Kube { Invoke-Checked kubectl (@("--context", $Ctx) + $args) }

function Test-Port($port) {
  $client = New-Object System.Net.Sockets.TcpClient
  try { return $client.ConnectAsync("127.0.0.1", $port).Wait(300) } catch { return $false } finally { $client.Dispose() }
}

function Wait-Until($what, $seconds, [scriptblock]$test) {
  $deadline = (Get-Date).AddSeconds($seconds)
  while (-not (& $test)) {
    if ((Get-Date) -gt $deadline) { throw "Timed out waiting for $what." }
    Start-Sleep -Seconds 3
  }
}

# 1. Tools ---------------------------------------------------------------
Step "Checking tools"
foreach ($tool in "docker", "kind", "kubectl", "python") {
  if (-not (Get-Command $tool -ErrorAction SilentlyContinue)) { throw "$tool is not installed or not on PATH." }
}
Ok "docker, kind, kubectl and python found"

# 2. Docker --------------------------------------------------------------
Step "Starting Docker"
docker info *> $null
if ($LASTEXITCODE -ne 0) {
  $desktop = Join-Path $env:ProgramFiles "Docker\Docker\Docker Desktop.exe"
  if (-not (Test-Path $desktop)) { throw "Docker is not running. Start Docker Desktop and run this script again." }
  Start-Process $desktop
  Write-Host "    Waiting for Docker Desktop..."
  Wait-Until "Docker" 240 { docker info *> $null; $LASTEXITCODE -eq 0 }
}
Ok "Docker is running"

# 3. Cluster -------------------------------------------------------------
Step "Preparing the kind cluster"
$fresh = -not ((kind get clusters 2>$null) -contains $Cluster)
if ($fresh) {
  Invoke-Checked kind @("create", "cluster", "--config", "kind-config.yaml", "--wait", "120s")
} else {
  Wait-Until "the cluster API" 180 { kubectl --context $Ctx get nodes *> $null; $LASTEXITCODE -eq 0 }
}
kubectl --context $Ctx get namespace $Ns *> $null
$deploy = $fresh -or $Rebuild -or ($LASTEXITCODE -ne 0)
Ok ($(if ($fresh) { "Created cluster '$Cluster'" } else { "Cluster '$Cluster' is up" }))

# 4. Images --------------------------------------------------------------
if ($deploy) {
  $freeGb = [math]::Round((Get-PSDrive ($env:TEMP.Substring(0, 1))).Free / 1GB, 1)
  if ($freeGb -lt 4) { throw "Only $freeGb GB free on the system drive. Building and loading the images needs about 4 GB. Free some space and run again." }

  Step "Building images (the first build downloads models and recordings and takes a while)"
  foreach ($name in $Images.Keys) {
    docker image inspect "${name}:local" *> $null
    if ($Rebuild -or $LASTEXITCODE -ne 0) {
      Write-Host "    Building $name"
      Invoke-Checked docker (@("build", "-t", "${name}:local") + $Images[$name])
    }
  }
  Step "Loading images into the cluster"
  # One image at a time keeps the temporary image archive small.
  foreach ($name in $Images.Keys) { Invoke-Checked kind @("load", "docker-image", "${name}:local", "--name", $Cluster) }

  # 5. Deploy ------------------------------------------------------------
  Step "Deploying services"
  Kube apply -f k8s/base/namespace.yaml -f k8s/kafka/
  Kube apply -k k8s/postgres
  Kube -n $Ns wait --for=condition=complete job/kafka-topics --timeout=300s
  Kube -n $Ns rollout status statefulset/postgres --timeout=180s
  Kube apply -f k8s/associator/ -f k8s/results-api/ -f k8s/carbon-signal/ -f k8s/carbon-controller/ -f k8s/pickers/
  Kube apply -k k8s/monitoring/prometheus
  Kube apply -k k8s/monitoring/grafana
  if ($Rebuild -and -not $fresh) {
    Invoke-Checked kubectl (@("--context", $Ctx, "-n", $Ns, "rollout", "restart") + ($OwnDeployments | ForEach-Object { "deployment/$_" }))
  }
}

Step "Waiting for all services to be ready"
# After a Docker restart, services crash until the cluster DNS is back, so wait for DNS and for every pod.
Kube -n kube-system rollout status deployment/coredns --timeout=180s
Kube -n $Ns rollout status statefulset/kafka --timeout=300s
Kube -n $Ns rollout status statefulset/postgres --timeout=300s
Kube -n $Ns wait --for=condition=available deployment --all --timeout=600s
Wait-Until "all pods to be ready" 600 {
  $pods = (kubectl --context $Ctx -n $Ns get pods -o json | Out-String | ConvertFrom-Json).items |
    Where-Object { $_.status.phase -ne "Succeeded" }
  $pods -and -not ($pods | Where-Object { -not $_.status.containerStatuses -or $_.status.containerStatuses.ready -contains $false })
}
Ok "All services are ready"

# 6. Host energy exporter ------------------------------------------------
Step "Preparing the host energy exporter"
if (-not (Test-Path $Python)) { Invoke-Checked python @("-m", "venv", ".venv") }
& $Python -c "import codecarbon" *> $null
if ($LASTEXITCODE -ne 0) { Invoke-Checked $Python @("-m", "pip", "install", "-q", "-r", "monitoring/requirements.txt") }
Ok "CodeCarbon installed"

# 7. Start background processes ------------------------------------------
$logs = Join-Path $env:TEMP "quakeshift"
New-Item -ItemType Directory -Force $logs -ErrorAction Stop | Out-Null
$background = @(
  @{ Name = "Console";       Port = 8000; Exe = "kubectl"; Args = "--context $Ctx -n $Ns port-forward svc/results-api 8000:8000" },
  @{ Name = "Grafana";       Port = 3000; Exe = "kubectl"; Args = "--context $Ctx -n $Ns port-forward svc/grafana 3000:3000" },
  @{ Name = "Prometheus";    Port = 9090; Exe = "kubectl"; Args = "--context $Ctx -n $Ns port-forward svc/prometheus 9090:9090" },
  @{ Name = "Host energy";   Port = 9105; Exe = $Python;   Args = "-m monitoring.host_energy" }
)
$started = @{}

function Start-Missing {
  foreach ($b in $background) {
    $proc = $started[$b.Name]
    if (($proc -and -not $proc.HasExited) -or (Test-Port $b.Port)) { continue }
    $log = Join-Path $logs ($b.Name -replace " ", "-")
    $started[$b.Name] = Start-Process $b.Exe -ArgumentList $b.Args -WindowStyle Hidden -PassThru `
      -RedirectStandardOutput "$log.out" -RedirectStandardError "$log.err"
  }
}

Step "Starting the console, Grafana, Prometheus and the energy exporter"
try {
  Start-Missing
  Wait-Until "the console on port 8000" 60 { Test-Port 8000 }

  Write-Host ""
  Write-Host "  QuakeShift is running" -ForegroundColor Green
  Write-Host "    Console   http://localhost:8000"
  Write-Host "    Grafana   http://localhost:3000/d/quakeshift"
  Write-Host "    Prometheus http://localhost:9090"
  Write-Host "    Logs      $logs"
  Write-Host ""
  Write-Host "  Keep this window open. Press Ctrl+C to stop." -ForegroundColor Yellow
  if (-not $NoBrowser) { Start-Process "http://localhost:8000" }

  # Restart a port-forward if it drops, for example after a pod restart.
  while ($true) { Start-Sleep -Seconds 5; Start-Missing }
} finally {
  foreach ($proc in $started.Values) { if (-not $proc.HasExited) { Stop-Process -Id $proc.Id -Force -ErrorAction SilentlyContinue } }
  Write-Host "`nStopped the port-forwards and the energy exporter. The cluster keeps running." -ForegroundColor Cyan
}

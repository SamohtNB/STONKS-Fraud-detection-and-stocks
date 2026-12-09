# Run from the lab folder: powershell -ExecutionPolicy Bypass -File tools\check_prereqs.ps1
$ok = $true
function Check($name, $pass, $detail, $fix) {
    if ($pass) { Write-Host "[ OK ] $name - $detail" -ForegroundColor Green }
    else { Write-Host "[FAIL] $name - $detail" -ForegroundColor Red; Write-Host "       Fix: $fix"; $script:ok = $false }
}

$ramGb = [math]::Round((Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory / 1GB, 1)
Check "RAM" ($ramGb -ge 8) "$ramGb GB installed" "8 GB minimum, 16 GB recommended"

$freeGb = [math]::Round((Get-PSDrive -Name ((Get-Location).Drive.Name)).Free / 1GB, 1)
Check "Free disk" ($freeGb -ge 10) "$freeGb GB free" "Free at least 10 GB"

$hv = (Get-CimInstance Win32_ComputerSystem).HypervisorPresent
Check "Virtualization" $hv "hypervisor present: $hv" "Enable virtualization in BIOS/UEFI and Windows features (WSL 2)"

$docker = Get-Command docker -ErrorAction SilentlyContinue
if (-not $docker) {
    # A terminal opened before the install has a stale PATH: fall back to the default install folder.
    $bin = "$env:ProgramFiles\Docker\Docker\resources\bin"
    if (Test-Path "$bin\docker.exe") { $env:Path += ";$bin"; $docker = Get-Command docker -ErrorAction SilentlyContinue }
}
Check "Docker CLI" ($null -ne $docker) "found: $($null -ne $docker)" "Install Docker Desktop, then restart this terminal"

if ($docker) {
    $engine = docker info --format "{{.ServerVersion}}" 2>$null
    Check "Docker engine" ($LASTEXITCODE -eq 0 -and $engine) "version: $engine" "Start Docker Desktop and wait until it is running"
    if ($LASTEXITCODE -eq 0 -and $engine) {
        $memBytes = [double](docker info --format "{{.MemTotal}}" 2>$null)
        $memGb = [math]::Round($memBytes / 1GB, 1)
        Check "Memory for Docker" ($memGb -ge 5.5) "$memGb GB" "Give Docker 6 GB (see PREREQUISITES.md step 2)"
        docker compose version *> $null
        Check "Docker Compose" ($LASTEXITCODE -eq 0) "available" "Update Docker Desktop"
    }
}

foreach ($port in 5432, 8888, 4040, 29092, 3000, 6379, 8000) {
    $busy = Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction SilentlyContinue
    Check "Port $port" (-not $busy) $(if ($busy) { "in use (PID $($busy[0].OwningProcess))" } else { "free" }) "Close the program using it, or stop the lab if it is already running"
}

try {
    Invoke-WebRequest -Uri "https://repo1.maven.org" -Method Head -UseBasicParsing -TimeoutSec 10 | Out-Null
    Check "Internet" $true "repo1.maven.org reachable" ""
} catch {
    Check "Internet" $false "cannot reach repo1.maven.org" "Needed for the first build"
}

if ($ok) { Write-Host "`nAll checks passed." -ForegroundColor Green } else { Write-Host "`nSome checks failed: fix them before class." -ForegroundColor Yellow; exit 1 }

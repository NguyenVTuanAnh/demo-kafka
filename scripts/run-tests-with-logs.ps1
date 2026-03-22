$ErrorActionPreference = "Stop"
$logfile = "C:\Users\dungdv135\project\demo-kafka\TEST_REPORT.md"

Add-Content -Path $logfile -Value "`n`n---`n`n## 🔍 KỊCH BẢN CHẠY LẠI CÓ KÈM DOCKER APPLICATION LOGS`n"

# Wait for services
Write-Host "Waiting for services..."
$servicesUp = $false
for ($i = 0; $i -lt 30; $i++) {
    try {
        $r = Invoke-RestMethod -Uri "http://localhost:8001/api/test/status" -UseBasicParsing -ErrorAction SilentlyContinue
        if ($r.topic -eq "order-events") {
            $servicesUp = $true; break
        }
    } catch {}
    Start-Sleep -Seconds 2
}

if (-Not $servicesUp) {
    Write-Host "Services did not come up in time!"
    exit 1
}

Start-Sleep -Seconds 5

function Log-Section {
    param([string]$title)
    $content = "`n### $title`n"
    Add-Content -Path $logfile -Value $content
}

function Log-Command {
    param([string]$cmd, [string]$out)
    $content = "```powershell`nPS> $cmd`n$out`n````n"
    Add-Content -Path $logfile -Value $content
}

function Log-Docker {
    param([string]$serviceName, [int]$lines=15)
    $dockerOut = docker logs --tail $lines $serviceName 2>&1 | Out-String
    $content = "**📝 Application Logs (`$ docker logs --tail $lines $serviceName`):**`n```log`n$($dockerOut.TrimEnd())`n````n"
    Add-Content -Path $logfile -Value $content
}


Log-Section "1. TC1 THROUGHPUT (Gửi 1000 messages)"

$cmd1 = 'Invoke-RestMethod -Uri "http://localhost:8001/api/test/flood?count=1000&ratePerSec=-1"'
$t1 = Invoke-RestMethod -Uri "http://localhost:8001/api/test/flood?count=1000&ratePerSec=-1" -UseBasicParsing
Log-Command $cmd1 ($t1 | ConvertTo-Json)

Start-Sleep -Seconds 2
Log-Docker "order-service" 10


Log-Section "2. TC6 FAN-OUT (Kiểm tra Fraud Detection nhận messages mới)"

$cmd2 = 'Invoke-RestMethod "http://localhost:8005/api/test/stats"'
$t2 = Invoke-RestMethod "http://localhost:8005/api/test/stats" -UseBasicParsing
Log-Command $cmd2 ($t2 | ConvertTo-Json)

Log-Docker "fraud-detection-service" 15


Log-Section "3. TC7 BACKPRESSURE (Lag 500ms cho Payment Service)"

$cmd3a = 'Invoke-RestMethod -Method Post "http://localhost:8004/api/test/delay?ms=500"'
Invoke-RestMethod -Method Post "http://localhost:8004/api/test/delay?ms=500" -UseBasicParsing | Out-Null
Log-Command $cmd3a "Delay set to 500ms"

$cmd3b = 'Invoke-RestMethod -Uri "http://localhost:8001/api/test/flood?count=100&ratePerSec=-1"'
$t3b = Invoke-RestMethod -Uri "http://localhost:8001/api/test/flood?count=100&ratePerSec=-1" -UseBasicParsing
Log-Command $cmd3b ($t3b | ConvertTo-Json)

Start-Sleep -Seconds 3

$cmd3c = 'Invoke-RestMethod "http://localhost:8004/api/test/stats"'
$t3c = Invoke-RestMethod "http://localhost:8004/api/test/stats" -UseBasicParsing
Log-Command $cmd3c ($t3c | ConvertTo-Json)

Log-Docker "payment-service" 15

Invoke-RestMethod -Method Delete "http://localhost:8004/api/test/delay" -UseBasicParsing | Out-Null


Log-Section "4. TC9 MULTI-GROUP (Lag độc lập cho từng hệ thống)"

Invoke-RestMethod -Method Post "http://localhost:8004/api/test/delay?ms=10" -UseBasicParsing | Out-Null
Invoke-RestMethod -Method Post "http://localhost:8003/api/test/delay?ms=100" -UseBasicParsing | Out-Null
# analytics is 500 default

$cmd4a = 'Invoke-RestMethod -Uri "http://localhost:8001/api/test/flood?count=50&ratePerSec=-1"'
$t4a = Invoke-RestMethod -Uri "http://localhost:8001/api/test/flood?count=50&ratePerSec=-1" -UseBasicParsing
Log-Command $cmd4a ($t4a | ConvertTo-Json)

Start-Sleep -Seconds 3

$aStat = Invoke-RestMethod "http://localhost:8006/api/test/stats" -UseBasicParsing
$cmd4b = 'Invoke-RestMethod "http://localhost:8006/api/test/stats"'
Log-Command $cmd4b ($aStat | ConvertTo-Json)

Log-Docker "analytics-service" 15

Write-Host "Done test generation!"

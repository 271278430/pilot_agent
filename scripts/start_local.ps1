$ErrorActionPreference = 'Stop'
$taskRoot = Split-Path -Parent $PSScriptRoot
$taskPython = Join-Path $taskRoot '.venv\Scripts\python.exe'
$taskEntryScript = Join-Path $taskRoot 'scripts\local_entry.py'
$taskState = Join-Path $taskRoot '.local\local-launch.json'
$taskLogRoot = Join-Path $taskRoot '.local\logs'
New-Item -ItemType Directory -Path $taskLogRoot -Force | Out-Null
$env:PYTHONPATH = Join-Path $taskRoot 'src'
$env:PILOT_HOST_ROOT = $taskRoot
$env:PYTHONDONTWRITEBYTECODE = '1'
$env:TEMP = Join-Path $taskRoot '.local\tmp'
$env:TMP = $env:TEMP
New-Item -ItemType Directory -Path $env:TEMP -Force | Out-Null
$env:PIP_CACHE_DIR = Join-Path $taskRoot '.cache\pip'
$env:npm_config_cache = Join-Path $taskRoot '.cache\npm'
if (Test-Path -LiteralPath $taskState) {
    $taskSaved = Get-Content -LiteralPath $taskState -Encoding UTF8 -Raw | ConvertFrom-Json
    $taskRunning = Get-CimInstance Win32_Process -Filter "ProcessId=$($taskSaved.host_pid)" -ErrorAction SilentlyContinue
    if ($taskRunning -and $taskRunning.CommandLine -and $taskRunning.CommandLine.Contains('pilot_host.cli') -and $taskRunning.CommandLine.Contains($taskRoot)) {
        Write-Output ("Pilot 已在运行：http://127.0.0.1:{0}" -f $taskSaved.entry_port)
        exit 0
    }
}
foreach ($taskFile in @($taskPython, $taskEntryScript)) {
    if (-not (Test-Path -LiteralPath $taskFile -PathType Leaf)) { throw "未找到启动文件：$taskFile" }
}
foreach ($taskPort in @(18888,18900)) {
    if (Get-NetTCPConnection -State Listen -LocalPort $taskPort -ErrorAction SilentlyContinue) {
        throw "端口 $taskPort 已被占用，请先核对现有服务。"
    }
}
# Start-Process joins ArgumentList without quoting array elements on Windows PowerShell.
# Windows paths cannot contain quotes. A trailing backslash before a closing quote must be doubled.
$taskRootArgument = '"' + ($taskRoot -replace '(\\+)$', '$1$1') + '"'
$taskHostArgs = "-B -m pilot_host.cli --root $taskRootArgument --port 18888"
$taskEntryArgs = "-B `"$taskEntryScript`" --root $taskRootArgument --port 18900"
$taskHost = Start-Process -FilePath $taskPython -ArgumentList $taskHostArgs -WorkingDirectory $taskRoot -WindowStyle Hidden -PassThru -RedirectStandardOutput (Join-Path $taskLogRoot 'local-host.log') -RedirectStandardError (Join-Path $taskLogRoot 'local-host.err')
$taskEntry = Start-Process -FilePath $taskPython -ArgumentList $taskEntryArgs -WorkingDirectory $taskRoot -WindowStyle Hidden -PassThru -RedirectStandardOutput (Join-Path $taskLogRoot 'local-entry.log') -RedirectStandardError (Join-Path $taskLogRoot 'local-entry.err')
$taskLaunch = @{ root=$taskRoot; host_pid=$taskHost.Id; entry_pid=$taskEntry.Id; host_port=18888; entry_port=18900; started_at=(Get-Date).ToString('o') } | ConvertTo-Json
$taskTemporary = "$taskState.$([Guid]::NewGuid().ToString('N')).tmp"
try {
    [System.IO.File]::WriteAllText($taskTemporary, $taskLaunch, [System.Text.UTF8Encoding]::new($false))
    if ([System.IO.File]::Exists($taskState)) {
        [System.IO.File]::Replace($taskTemporary, $taskState, [NullString]::Value)
    } else {
        [System.IO.File]::Move($taskTemporary, $taskState)
    }
} finally {
    [System.IO.File]::Delete($taskTemporary)
}
Write-Output 'Pilot 启动中：http://127.0.0.1:18900'

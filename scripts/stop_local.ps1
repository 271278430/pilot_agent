$ErrorActionPreference = 'Stop'
$taskRoot = Split-Path -Parent $PSScriptRoot
$taskState = Join-Path $taskRoot '.local\local-launch.json'
function Wait-PilotPortsReleased {
    $taskWait = [Diagnostics.Stopwatch]::StartNew()
    while ($true) {
        try {
            $taskListeners = @(Get-NetTCPConnection -ErrorAction Stop | Where-Object { $_.State -eq 'Listen' -and $_.LocalPort -in @(18888,18900) })
        } catch { throw '无法核实 Pilot 监听端口的状态。' }
        if (-not $taskListeners.Count) { return }
        if ($taskWait.Elapsed.TotalSeconds -ge 5) {
            $taskRemaining = ($taskListeners.LocalPort | Sort-Object -Unique) -join ', '
            throw "端口 $taskRemaining 仍在监听，请核对占用者。"
        }
        Start-Sleep -Milliseconds 200
    }
}
if (-not (Test-Path -LiteralPath $taskState)) { Wait-PilotPortsReleased; Write-Output '没有本地启动记录。'; exit 0 }
$taskSaved = Get-Content -LiteralPath $taskState -Encoding UTF8 -Raw | ConvertFrom-Json
if ($taskSaved.root -ne $taskRoot) { throw '启动记录目录不匹配。' }
$taskPython = Join-Path $taskRoot '.venv\Scripts\python.exe'
$taskEntryScript = Join-Path $taskRoot 'scripts\local_entry.py'
$taskSnapshot = @(Get-CimInstance Win32_Process)
$taskPins = [Collections.Generic.List[IDisposable]]::new()
$taskOrdered = [Collections.Generic.List[object]]::new()
if (-not ('PilotLocalProcess' -as [type])) {
    Add-Type -TypeDefinition @'
using System;
using System.ComponentModel;
using System.Runtime.InteropServices;
using Microsoft.Win32.SafeHandles;

public sealed class PilotLocalProcess : IDisposable {
    [DllImport("kernel32.dll", SetLastError=true)]
    private static extern SafeProcessHandle OpenProcess(int access, bool inherit, int pid);
    [DllImport("kernel32.dll", SetLastError=true)]
    private static extern bool GetProcessTimes(SafeProcessHandle process, out long created, out long exited, out long kernel, out long user);
    [DllImport("kernel32.dll", SetLastError=true)]
    private static extern bool TerminateProcess(SafeProcessHandle process, uint exitCode);
    [DllImport("kernel32.dll", SetLastError=true)]
    private static extern uint WaitForSingleObject(SafeProcessHandle process, uint milliseconds);

    private readonly SafeProcessHandle handle;
    public readonly long Created;
    private PilotLocalProcess(SafeProcessHandle handle, long created) { this.handle = handle; Created = created; }

    public static PilotLocalProcess Open(int pid) {
        const int terminate = 1, queryLimitedInformation = 0x1000, synchronize = 0x100000;
        var handle = OpenProcess(terminate | queryLimitedInformation | synchronize, false, pid);
        if (handle.IsInvalid) {
            int error = Marshal.GetLastWin32Error();
            handle.Dispose();
            if (error == 87) return null;
            throw new Win32Exception(error);
        }
        long created, exited, kernel, user;
        if (GetProcessTimes(handle, out created, out exited, out kernel, out user)) return new PilotLocalProcess(handle, created);
        int failure = Marshal.GetLastWin32Error();
        handle.Dispose();
        throw new Win32Exception(failure);
    }

    public bool Matches(DateTime snapshotTime) { return Created / 10 == snapshotTime.ToFileTimeUtc() / 10; }
    public void Stop() {
        if (!TerminateProcess(handle, 1)) {
            int error = Marshal.GetLastWin32Error();
            if (WaitForSingleObject(handle, 0) == 0) return;
            throw new Win32Exception(error);
        }
        uint status = WaitForSingleObject(handle, 5000);
        if (status == 258) throw new TimeoutException("Pilot process did not exit within five seconds");
        if (status != 0) throw new Win32Exception(Marshal.GetLastWin32Error());
    }
    public void Dispose() { handle.Dispose(); }
}
'@
}
function Add-PilotProcessTree($taskParent, $taskPin) {
    foreach ($taskChild in $taskSnapshot) {
        if ($taskChild.ParentProcessId -ne $taskParent.ProcessId -or -not $taskChild.CreationDate -or
            $taskChild.CreationDate.ToFileTimeUtc() -lt $taskParent.CreationDate.ToFileTimeUtc() -or $taskChild.ProcessId -eq $taskParent.ProcessId) { continue }
        $taskChildPin = [PilotLocalProcess]::Open($taskChild.ProcessId)
        if ($null -eq $taskChildPin) { continue }
        $taskPins.Add($taskChildPin)
        if (-not $taskChildPin.Matches($taskChild.CreationDate)) { continue }
        if ($taskChildPin.Created -eq $taskPin.Created) { throw '父子进程创建时刻相同，无法核实归属。' }
        if ($taskChildPin.Created -gt $taskPin.Created) { Add-PilotProcessTree $taskChild $taskChildPin }
    }
    $taskOrdered.Add($taskPin)
}
try {
    $taskHasTimes = $taskSaved.PSObject.Properties.Name -contains 'host_created_filetime' -or $taskSaved.PSObject.Properties.Name -contains 'entry_created_filetime'
    foreach ($taskRole in @('host','entry')) {
        $taskPid = [int]$taskSaved."${taskRole}_pid"
        if ($taskPid -le 0) { continue }
        $taskProcess = $taskSnapshot | Where-Object ProcessId -eq $taskPid
        if (-not $taskProcess) { continue }
        $taskArguments = if ($taskRole -eq 'host') { "-B -m pilot_host.cli --root `"$taskRoot`" --port 18888" }
                         else { "-B `"$taskEntryScript`" --root `"$taskRoot`" --port 18900" }
        $taskCommands = @("`"$taskPython`" $taskArguments")
        if ($taskPython -notmatch '\s') { $taskCommands += "$taskPython $taskArguments" }
        if (@($taskProcess).Count -ne 1 -or -not $taskProcess.CreationDate -or $taskProcess.ExecutablePath -ne $taskPython -or
            ([string]$taskProcess.CommandLine).TrimEnd([char[]]" `t") -notin $taskCommands) { throw '进程身份已改变，请先核对。' }
        $taskPin = [PilotLocalProcess]::Open($taskPid)
        if ($null -eq $taskPin) { continue }
        $taskPins.Add($taskPin)
        $taskExpected = $taskSaved."${taskRole}_created_filetime"
        if (-not $taskPin.Matches($taskProcess.CreationDate) -or
            ($taskHasTimes -and $taskExpected -cne [string]$taskPin.Created) -or
            (-not $taskHasTimes -and (-not $taskSaved.started_at -or $taskPin.Created -gt ([DateTimeOffset]$taskSaved.started_at).ToFileTime()))) {
            throw '进程代次与启动记录不匹配。'
        }
        Add-PilotProcessTree $taskProcess $taskPin
    }
    foreach ($taskPin in $taskOrdered) { $taskPin.Stop() }
} finally {
    foreach ($taskPin in $taskPins) { $taskPin.Dispose() }
}
Wait-PilotPortsReleased
Write-Output '本地 Pilot 已停止，历史和文件已保留。'

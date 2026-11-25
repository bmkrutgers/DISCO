param([string]$VMName)
$ErrorActionPreference = 'Stop'
$vbox = Join-Path $env:ProgramFiles 'Oracle\VirtualBox\VBoxManage.exe'
$machines = @(& $vbox list vms)
if ($LASTEXITCODE -ne 0) { throw 'Run this in PowerShell as the Windows account that owns the Ubuntu VM.' }
$project = [IO.Path]::GetFullPath($PSScriptRoot).TrimEnd('\')
$candidates = @(foreach ($line in $machines) {
    if ($line -notmatch '^"(.+)" \{([a-f0-9-]+)\}$') { continue }
    $name, $id = $Matches[1], $Matches[2]
    if ($VMName) {
        if ($VMName -eq $name -or $VMName -eq $id) { $id }
        continue
    }
    $info = @(& $vbox showvminfo $id --machinereadable)
    if ($LASTEXITCODE -ne 0) { throw "Cannot read settings for $name" }
    foreach ($entry in $info) {
        if ($entry -match '^SharedFolderPathMachineMapping\d+="(.+)"$') {
            $share = [IO.Path]::GetFullPath($Matches[1].Replace('\\','\')).TrimEnd('\')
            if ($project -eq $share -or $project.StartsWith($share+'\', [StringComparison]::OrdinalIgnoreCase)) {
                $id
                break
            }
        }
    }
})
if (!$VMName -and $candidates.Count -gt 1) {
    # The Ubuntu worker is writing through this share. If only one matching VM
    # is running, the active worker identifies which controller to register.
    $heartbeat = Join-Path $project 'experiment-queue\worker.json'
    if (Test-Path -LiteralPath $heartbeat) {
        $worker = Get-Content -LiteralPath $heartbeat -Raw | ConvertFrom-Json
        $age = [DateTimeOffset]::UtcNow.ToUnixTimeSeconds() - $worker.unix_time
        if ($age -ge -5 -and $age -lt 45 -and $worker.status -in @('running','idle','manual campaign active')) {
            $running = @(& $vbox list runningvms)
            if ($LASTEXITCODE -eq 0) {
                $active = @(foreach ($line in $running) {
                    if ($line -match '^".+" \{([a-f0-9-]+)\}$' -and $Matches[1] -in $candidates) {
                        $Matches[1]
                    }
                })
                if ($active.Count -eq 1) { $candidates = $active }
            }
        }
    }
}
if ($candidates.Count -ne 1) {
    throw "Specify -VMName with the Ubuntu VM's exact name. Registered VMs: $($machines -join ', ')"
}
$id = $candidates[0]
$startup = [Environment]::GetFolderPath('Startup')
$shortcut = (New-Object -ComObject WScript.Shell).CreateShortcut((Join-Path $startup 'DISCO Ubuntu controller.lnk'))
$shortcut.TargetPath = $vbox
$shortcut.Arguments = "startvm $id --type headless"
$shortcut.WindowStyle = 7
$shortcut.Save()
$state = @(& $vbox showvminfo $id --machinereadable)
if ($LASTEXITCODE -ne 0) { throw 'Autostart installed, but the current VM state could not be read.' }
if ($state -contains 'VMState="poweroff"' -or $state -contains 'VMState="saved"') {
    & $vbox startvm $id --type headless
    if ($LASTEXITCODE -ne 0) { throw 'Autostart installed, but VirtualBox could not start the VM.' }
}
Write-Output "Headless startup installed for VM $id at Windows sign-in."

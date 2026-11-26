param([string]$Remote = 'https://github.com/bmkrutgers/DISCO.git')
$ErrorActionPreference = 'Stop'
$bundle = Join-Path $PSScriptRoot 'DISCO-history.bundle'
$repo = Join-Path ([IO.Path]::GetTempPath()) ('disco-publish-' + [Guid]::NewGuid().ToString('N'))

function Run-Git {
    & git @args
    if ($LASTEXITCODE -ne 0) { throw 'Git reported an error. See the message above.' }
}

Run-Git clone --quiet --branch main $bundle $repo
Run-Git -C $repo remote set-url origin $Remote
$commit = Run-Git -C $repo rev-parse HEAD
$heads = @(Run-Git -C $repo ls-remote --heads origin)
$branch = 'main'
if ($heads.Count -gt 0) {
    $main = $heads | Where-Object { $_ -match '\srefs/heads/main$' }
    if ($main) {
        Run-Git -C $repo fetch --quiet origin refs/heads/main
        & git -C $repo merge-base --is-ancestor FETCH_HEAD HEAD
        if ($LASTEXITCODE -gt 1) { throw 'Git could not check the main branch history.' }
        if ($LASTEXITCODE -eq 1) { $branch = 'disco-snapshot-' + $commit.Substring(0,7) }
    } else {
        $branch = 'disco-snapshot-' + $commit.Substring(0,7)
    }
}
Run-Git -C $repo push origin "HEAD:refs/heads/$branch"
$head = Run-Git -C $repo ls-remote origin "refs/heads/$branch"
if (($head -split '\s+')[0] -ne $commit) { throw 'Could not verify the uploaded commit.' }
Write-Output "Uploaded $commit to $branch."

# Read-only logical file sizes. Compare only equivalent database scopes.
[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)][string] $MiniInflux,
    [string] $InfluxDb,
    [string] $Repacked
)
$ErrorActionPreference = 'Stop'

function Get-Footprint([string] $Label, [string] $Root) {
    $dir = Get-Item -LiteralPath $Root -ErrorAction Stop
    if (-not $dir.PSIsContainer) { throw "Not a directory: $Root" }
    $files = @(Get-ChildItem -LiteralPath $dir.FullName -Force -File -Recurse)
    $total = [long](($files | Measure-Object -Property Length -Sum).Sum)
    $separators = [char[]]@('\', '/')
    $prefix = $dir.FullName.TrimEnd($separators)
    $groups = $files | Group-Object -Property {
        $relative = $_.FullName.Substring($prefix.Length).TrimStart($separators)
        $top = ($relative -split '[\\/]', 2)
        $area = if ($top.Count -gt 1) { $top[0] } else { '.' }
        $kind = if ($_.Extension) { $_.Extension.ToLowerInvariant() } else { '(none)' }
        "$area/$kind"
    }
    [pscustomobject] @{
        Name = $Label
        Bytes = $total
        GiB = [math]::Round($total / 1GB, 3)
        Files = $files.Count
        Groups = @($groups | ForEach-Object {
            $bytes = [long](($_.Group | Measure-Object -Property Length -Sum).Sum)
            [pscustomobject] @{ AreaAndExtension = $_.Name; Files = $_.Count; Bytes = $bytes }
        } | Sort-Object -Descending -Property Bytes)
    }
}
$out = @(Get-Footprint 'MiniInflux-original' $MiniInflux)
if ($InfluxDb) { $out += Get-Footprint 'InfluxDB-restored' $InfluxDb }
if ($Repacked) { $out += Get-Footprint 'MiniInflux-repacked' $Repacked }
[pscustomobject] @{ Scope = 'Logical bytes by first subdirectory and extension; not allocated NTFS bytes'; Directories = $out } |
    ConvertTo-Json -Depth 5

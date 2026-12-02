@echo off
setlocal
set "OPENALEX_LAUNCH_ROOT=%~dp0."
set "OPENALEX_LAUNCH_SELF=%~f0"
powershell.exe -NoProfile -ExecutionPolicy Bypass -Command "$source = [IO.File]::ReadAllText($env:OPENALEX_LAUNCH_SELF); $marker = [regex]::Match($source, '(?m)^:__OPENALEX_POWERSHELL__\r?$'); if (-not $marker.Success) { exit 2 }; & ([ScriptBlock]::Create($source.Substring($marker.Index + $marker.Length)))"
exit /b %errorlevel%
:__OPENALEX_POWERSHELL__
$ErrorActionPreference = 'Stop'
$root = if ($env:OPENALEX_LAUNCH_ROOT) {
    [IO.Path]::GetFullPath($env:OPENALEX_LAUNCH_ROOT)
} else {
    $PSScriptRoot
}
$env:OPENALEX_LAUNCH_ROOT = $root
Set-Location -LiteralPath $root
if (-not $env:OPENALEX_SCHEMA_PATH -and (Test-Path -LiteralPath './schema.sql' -PathType Leaf)) {
    $env:OPENALEX_SCHEMA_PATH = './schema.sql'
}
if (-not (Test-Path Env:OPENALEX_DEFAULT_REMOTE_READER_PASSWORD)) {
    $env:OPENALEX_DEFAULT_REMOTE_READER_PASSWORD = ''
}

Write-Host '1. Запустить с текущими настройками'
Write-Host '2. Применить local и запустить'
Write-Host '3. Применить remote и запустить'
Write-Host '4. Выход'
switch (Read-Host 'Выберите пункт') {
    '1' { $choice = 'current' }
    '2' { $choice = 'local' }
    '3' { $choice = 'remote' }
    '4' { exit 0 }
    default { Write-Host 'Неизвестный пункт.'; exit 1 }
}
if ($choice -ne 'current' -and (Test-Path -LiteralPath 'config/app.toml')) {
    if ((Read-Host "Заменить config/app.toml шаблоном ${choice}? [y/N]") -ne 'y') { exit 0 }
}

$platform = & docker version --format '{{.Server.Os}}/{{.Server.Arch}}'
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
if ($platform -notin @('linux/amd64', 'linux/arm64')) { throw "Неподдерживаемая платформа Docker: $platform" }
$imageDirectory = Join-Path $root ('images/' + $platform.Replace('/', '-'))
$bundled = (Test-Path -LiteralPath images -PathType Container) -or (Test-Path -LiteralPath './schema.sql' -PathType Leaf)

function Get-LocalImageIdentity([string] $tag) {
    $ErrorActionPreference = 'Continue'
    $identity = & docker image inspect --platform $platform --format '{{.Id}} {{.Os}}/{{.Architecture}}' $tag 2>$null
    if ($LASTEXITCODE -ne 0) {
        $identity = & docker image inspect --format '{{.Id}} {{.Os}}/{{.Architecture}}' $tag 2>$null
    }
    if ($LASTEXITCODE -eq 0) { return $identity }
}

function Confirm-Image([string] $role, [string] $tag) {
    $expected = ''
    $archive = Join-Path $imageDirectory "$role.tar"
    if ($bundled) {
        $reference = Join-Path $imageDirectory "$role.ref"
        if (-not (Test-Path -LiteralPath $reference -PathType Leaf)) {
            throw "Нет описания образа $role для ${platform}: $reference"
        }
        $fields = (Get-Content -LiteralPath $reference -Raw).Trim() -split '\s+'
        if ($fields.Count -ne 3 -or $fields[2] -cne "$role.tar" -or
            $fields[0] -cnotmatch '^[a-z0-9][a-z0-9._:/-]*:[A-Za-z0-9_][A-Za-z0-9_.-]*$' -or
            $fields[1] -cnotmatch '^sha256:[a-f0-9]{64}(,sha256:[a-f0-9]{64})?$') {
            throw "Некорректное описание образа $role для ${platform}: $reference"
        }
        $tag, $expected = $fields[0], $fields[1]
    }
    $actual = Get-LocalImageIdentity $tag
    if ($actual -and ($actual -split ' ')[1] -ceq $platform -and
        (-not $expected -or (($expected -split ',') -ccontains ($actual -split ' ')[0]))) {
        return $tag
    }
    if (-not $bundled) {
        throw "Локальный образ $tag для $platform отсутствует. Соберите или загрузите его перед запуском."
    }
    if (-not (Test-Path -LiteralPath $archive -PathType Leaf)) {
        throw "Нет файла образа ${tag}: $archive"
    }
    & docker image load -i $archive | Out-Host
    if ($LASTEXITCODE -ne 0) { throw "Не удалось загрузить образ $tag из $archive." }
    $actual = Get-LocalImageIdentity $tag
    if (-not $actual -or ($actual -split ' ')[1] -cne $platform -or
        ($expected -split ',') -cnotcontains ($actual -split ' ')[0]) {
        throw "Образ $tag из $archive не совпадает с ожидаемым ID $expected или платформой $platform."
    }
    return $tag
}

$env:OPENALEX_PYTHON_IMAGE = Confirm-Image python 'openalex/python-report:0.1.0'

$runtime = Join-Path $root ('.launch-' + [Guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Force -Path results | Out-Null
New-Item -ItemType Directory -Path $runtime | Out-Null
try {
    $image = $env:OPENALEX_PYTHON_IMAGE
    $configPath = Join-Path $root 'config'
    $helperArgs = @('run', '--rm', '--pull=never', '--env', 'OPENALEX_LAUNCH_ROOT', '--volume',
        "${configPath}:/workspace/config", '--volume', "${runtime}:/workspace/runtime")
    & docker @helperArgs $image python -m openalex_report.launcher plan $choice
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    $project = (Get-Content -LiteralPath (Join-Path $runtime 'project') -Raw).Trim()
    $volume = 'new'
    $startsClickhouse = Test-Path -LiteralPath (Join-Path $runtime 'start-clickhouse')
    if ($startsClickhouse) {
        $env:OPENALEX_CLICKHOUSE_IMAGE = Confirm-Image clickhouse 'clickhouse/clickhouse-server:26.9.40.9'
        $volumes = & docker volume ls --quiet
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
        if ($volumes -contains "${project}_clickhouse_data") { $volume = 'existing' }
    }
    if ($bundled -and (Test-Path -LiteralPath (Join-Path $runtime 'start-go'))) {
        $env:OPENALEX_GO_IMAGE = Confirm-Image go-etl 'openalex/go-etl:unconfigured'
    }
    $envArgs = @()
    foreach ($name in (Get-Content -LiteralPath (Join-Path $runtime 'env-names'))) {
        $envArgs += @('--env', $name)
    }
    & docker @helperArgs @envArgs $image python -m openalex_report.launcher prepare $volume
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    if (-not $bundled -and (Test-Path -LiteralPath (Join-Path $runtime 'go-hash'))) {
        Confirm-Image go-etl $env:OPENALEX_GO_IMAGE | Out-Null
    }

    $composeArgs = @('compose', '--project-directory', $root, '-p', $project, '-f',
        (Join-Path $root 'compose.yaml'), '-f', (Join-Path $runtime 'compose.json'))
    $managedClickhouse = 0
    $managedGo = 0
    $goContainers = @('ps', '--filter', "label=com.docker.compose.project=$project",
        '--filter', 'label=com.docker.compose.service=go-etl')
    if ($startsClickhouse) {
        & docker @composeArgs up -d --wait --no-recreate clickhouse
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
        $managedClickhouse = 1
    }
    $goHashPath = Join-Path $runtime 'go-hash'
    if (Test-Path -LiteralPath $goHashPath) {
        $fingerprint = (Get-Content -LiteralPath $goHashPath -Raw).Trim()
        $labels = & docker @goContainers --format '{{.Labels}}'
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
        if (-not $labels) {
            & docker @composeArgs up -d go-etl
            if ($LASTEXITCODE -eq 0) { $managedGo = 1 }
            else { Write-Warning 'Go не запущен. TUI откроется с доступными данными.' }
        } elseif ($labels -like "*org.openalex.go-config=$fingerprint*") {
            $managedGo = 1
        } else {
            Write-Warning 'Go уже работает с другой конфигурацией. Завершите прежнюю загрузку перед сменой подключения.'
            exit 1
        }
    }

    $hostZone = [TimeZoneInfo]::Local.Id
    $hostOffset = [DateTimeOffset]::Now.ToString('zzz', [Globalization.CultureInfo]::InvariantCulture).Replace(':', '')
    $runArgs = @('run', '--rm', '--no-deps', '--env', "OPENALEX_MANAGED_GO=$managedGo",
        '--env', "OPENALEX_MANAGED_CLICKHOUSE=$managedClickhouse", '--env', "OPENALEX_HOST_TIMEZONE=$hostZone",
        '--env', "OPENALEX_HOST_UTC_OFFSET=$hostOffset", 'tui')
    & docker @composeArgs @runArgs
    $status = $LASTEXITCODE
    if ($status -eq 20) {
        if ($managedGo -eq 1) {
            & docker @composeArgs stop go-etl
            if ($LASTEXITCODE -ne 0) {
                Write-Warning 'Остановку Go не удалось подтвердить. ClickHouse оставлен запущенным.'
                exit 1
            }
        }
        if ($managedClickhouse -eq 1) {
            $runningGo = & docker @goContainers --quiet
            if ($LASTEXITCODE -ne 0 -or $runningGo) {
                Write-Warning 'Остановку Go не удалось подтвердить. ClickHouse оставлен запущенным.'
                exit 1
            }
            & docker @composeArgs stop clickhouse
            if ($LASTEXITCODE -ne 0) {
                Write-Warning 'Остановку ClickHouse не удалось подтвердить.'
                exit 1
            }
        }
        exit 0
    }
    exit $status
} finally {
    $resolved = (Resolve-Path -LiteralPath $runtime).ProviderPath
    $launchRoot = [IO.Path]::GetFullPath((Join-Path $root '.launch-'))
    if ($resolved -eq $runtime -and $resolved.StartsWith($launchRoot, [StringComparison]::OrdinalIgnoreCase)) {
        Remove-Item -LiteralPath $resolved -Recurse -Force
    }
}

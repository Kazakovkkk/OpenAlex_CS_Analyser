#!/bin/sh
set -eu

root=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)
cd "$root"
if [ -z "${OPENALEX_SCHEMA_PATH:-}" ] && [ -f ./schema.sql ]; then
    export OPENALEX_SCHEMA_PATH=./schema.sql
fi
: "${OPENALEX_DEFAULT_REMOTE_READER_PASSWORD:=}"
export OPENALEX_DEFAULT_REMOTE_READER_PASSWORD

printf '%s\n' '1. Запустить с текущими настройками' '2. Применить local и запустить' \
    '3. Применить remote и запустить' '4. Выход'
printf '%s' 'Выберите пункт: '
IFS= read -r selection || exit 0
case "$selection" in
    1) choice=current ;;
    2) choice=local ;;
    3) choice=remote ;;
    4) exit 0 ;;
    *) printf '%s\n' 'Неизвестный пункт.' >&2; exit 1 ;;
esac
if [ "$choice" != current ] && [ -f config/app.toml ]; then
    printf 'Заменить config/app.toml шаблоном %s? [y/N] ' "$choice"
    IFS= read -r confirm || exit 0
    case "$confirm" in y|Y) ;; *) exit 0 ;; esac
fi

platform=$(docker version --format '{{.Server.Os}}/{{.Server.Arch}}')
case "$platform" in
    linux/amd64|linux/arm64) image_dir="$root/images/${platform%/*}-${platform#*/}" ;;
    *) printf 'Неподдерживаемая платформа Docker: %s\n' "$platform" >&2; exit 1 ;;
esac
bundled=false
if [ -d images ] || [ -f ./schema.sql ]; then bundled=true; fi

inspect_image() {
    format='{{.Id}} {{.Os}}/{{.Architecture}}'
    docker image inspect --platform "$platform" --format "$format" "$1" 2>/dev/null ||
        docker image inspect --format "$format" "$1" 2>/dev/null
}

matches_image() {
    [ "${1#* }" = "$platform" ] || return 1
    if [ -z "$expected" ]; then return 0; fi
    case ",$expected," in *",${1%% *},"*) return 0 ;; esac
    return 1
}

ensure_image() {
    role=$1
    tag=$2
    expected=
    archive="$image_dir/$role.tar"
    if "$bundled"; then
        reference="$image_dir/$role.ref"
        if [ ! -f "$reference" ] || ! IFS=' ' read -r tag expected filename extra < "$reference" ||
            [ "$filename" != "$role.tar" ] || [ -n "$extra" ] ||
            ! printf '%s\n' "$tag" | grep -Eq '^[a-z0-9][a-z0-9._:/-]*:[A-Za-z0-9_][A-Za-z0-9_.-]*$' ||
            ! printf '%s\n' "$expected" | grep -Eq '^sha256:[a-f0-9]{64}(,sha256:[a-f0-9]{64})?$'; then
            printf 'Нет корректного описания образа %s для %s: %s\n' "$role" "$platform" "$reference" >&2
            return 1
        fi
    fi
    if actual=$(inspect_image "$tag") && matches_image "$actual"; then
        printf '%s\n' "$tag"
        return
    fi
    if ! "$bundled"; then
        printf 'Локальный образ %s для %s отсутствует. Соберите или загрузите его перед запуском.\n' "$tag" "$platform" >&2
        return 1
    fi
    if [ ! -f "$archive" ] || ! docker image load -i "$archive" >&2; then
        printf 'Не удалось загрузить образ %s из %s.\n' "$tag" "$archive" >&2
        return 1
    fi
    if ! actual=$(inspect_image "$tag") || ! matches_image "$actual"; then
        printf 'Образ %s из %s не совпадает с ожидаемым ID %s или платформой %s.\n' "$tag" "$archive" "$expected" "$platform" >&2
        return 1
    fi
    printf '%s\n' "$tag"
}

OPENALEX_PYTHON_IMAGE=$(ensure_image python openalex/python-report:0.1.0)
export OPENALEX_PYTHON_IMAGE

mkdir -p results
runtime=$(mktemp -d "$root/.launch-XXXXXXXX")
trap 'rm -rf -- "$runtime"' 0
trap 'exit 130' INT
trap 'exit 143' TERM
identity="$(id -u):$(id -g)"
image=$OPENALEX_PYTHON_IMAGE
helper() {
    docker run --rm --pull=never --user "$identity" \
        --env "OPENALEX_LAUNCH_ROOT=$root" \
        --volume "$root/config:/workspace/config" --volume "$runtime:/workspace/runtime" "$@"
}
helper "$image" python -m openalex_report.launcher plan "$choice"
project=$(cat "$runtime/project")
volume=new
if [ -f "$runtime/start-clickhouse" ]; then
    OPENALEX_CLICKHOUSE_IMAGE=$(ensure_image clickhouse clickhouse/clickhouse-server:26.9.40.9)
    export OPENALEX_CLICKHOUSE_IMAGE
    volumes=$(docker volume ls --quiet)
    if printf '%s\n' "$volumes" | grep -Fxq "${project}_clickhouse_data"; then
        volume=existing
    fi
fi
if "$bundled" && [ -f "$runtime/start-go" ]; then
    OPENALEX_GO_IMAGE=$(ensure_image go-etl openalex/go-etl:unconfigured)
    export OPENALEX_GO_IMAGE
fi
set --
while IFS= read -r name; do
    set -- "$@" --env "$name"
done < "$runtime/env-names"
helper "$@" "$image" python -m openalex_report.launcher prepare "$volume"
if ! "$bundled" && [ -f "$runtime/go-hash" ]; then
    ensure_image go-etl "$OPENALEX_GO_IMAGE" >/dev/null
fi

compose() {
    docker compose --project-directory "$root" -p "$project" -f "$root/compose.yaml" \
        -f "$runtime/compose.json" "$@"
}
go_containers() {
    docker ps --filter "label=com.docker.compose.project=$project" \
        --filter 'label=com.docker.compose.service=go-etl' "$@"
}
managed_clickhouse=0
managed_go=0
if [ -f "$runtime/start-clickhouse" ]; then
    compose up -d --wait --no-recreate clickhouse
    managed_clickhouse=1
fi
if [ -f "$runtime/go-hash" ]; then
    fingerprint=$(cat "$runtime/go-hash")
    labels=$(go_containers --format '{{.Labels}}')
    if [ -z "$labels" ]; then
        if compose up -d go-etl; then managed_go=1
        else printf '%s\n' 'Go не запущен. TUI откроется с доступными данными.' >&2; fi
    else
        case "$labels" in
            *"org.openalex.go-config=$fingerprint"*) managed_go=1 ;;
            *) printf '%s\n' 'Go уже работает с другой конфигурацией. Завершите прежнюю загрузку перед сменой подключения.' >&2
               exit 1 ;;
        esac
    fi
fi

status=0
host_zone=${TZ:-}
host_zone=${host_zone#:}
if [ -z "$host_zone" ]; then
    host_zone=$(readlink /etc/localtime 2>/dev/null || :)
    case "$host_zone" in
        */zoneinfo/*) host_zone=${host_zone#*/zoneinfo/} ;;
        *) host_zone= ;;
    esac
    if [ -z "$host_zone" ] && [ -r /etc/timezone ]; then
        IFS= read -r host_zone < /etc/timezone || :
    fi
fi
case "$host_zone" in */zoneinfo/*) host_zone=${host_zone#*/zoneinfo/} ;; esac
host_offset=$(date +%z)
compose run --rm --no-deps --user "$identity" --env "OPENALEX_MANAGED_GO=$managed_go" \
    --env "OPENALEX_MANAGED_CLICKHOUSE=$managed_clickhouse" --env "OPENALEX_HOST_TIMEZONE=$host_zone" \
    --env "OPENALEX_HOST_UTC_OFFSET=$host_offset" tui || status=$?
if [ "$status" -eq 20 ]; then
    if [ "$managed_go" -eq 1 ] && ! compose stop go-etl; then
        printf '%s\n' 'Остановку Go не удалось подтвердить. ClickHouse оставлен запущенным.' >&2
        exit 1
    fi
    if [ "$managed_clickhouse" -eq 1 ]; then
        if ! running_go=$(go_containers --quiet) || [ -n "$running_go" ]; then
            printf '%s\n' 'Остановку Go не удалось подтвердить. ClickHouse оставлен запущенным.' >&2
            exit 1
        fi
        if ! compose stop clickhouse; then
            printf '%s\n' 'Остановку ClickHouse не удалось подтвердить.' >&2
            exit 1
        fi
    fi
    exit 0
fi
exit "$status"

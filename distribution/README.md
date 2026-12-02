# Дистрибутив OpenAlex

Дистрибутив запускает загрузку снимка OpenAlex в локальный ClickHouse или создаёт HTML-отчёт из опубликованных результатов на сервере проекта.

## Запуск из ZIP

Требуется Docker с Linux-контейнерами и Docker Compose. Распакуйте архив в отдельную папку, откройте её и запустите лаунчер.

- Windows — `launch.bat`.
- Linux и macOS — `sh ./launch.sh`.

Выберите профиль в меню.

| Профиль | Что делать в интерфейсе |
| --- | --- |
| `local` | Нажмите «Скачать/обновить данные» и дождитесь завершения загрузки. Затем выберите «Обновить результаты анализа» и «Создать отчёт». |
| `remote` | Выберите «Создать отчёт» и подтвердите использование опубликованного комплекта с сервера проекта. Если выпуск требует пароль чтения, задайте его в переменной `CLICKHOUSE_REPORT_READER_GEO_PASSWORD` перед запуском. |

Готовый HTML-отчёт сохраняется в `results/`. В его имя входят версия использованных данных и время экспорта, например `report-v3-2026-12-01_23-45-18.html`. Для ручной настройки отредактируйте `config/app.toml` и при запуске выберите «Запустить с текущими настройками». Применение профиля сохраняет предыдущий конфиг в `config/app.toml.old`. Для своего ClickHouse укажите в `clickhouse.reader_password_env` имя отдельной переменной окружения и задайте в ней пароль чтения.

## Сборка выпуска

Для сборки нужны Python 3.10+, Docker с Buildx и поддержка платформ, для которых выпускается архив. Команды выполняются из корня репозитория.

1. Соберите образы Go и Python и загрузите ClickHouse для первой платформы. Пример для `linux/amd64`.

   ```sh
   docker buildx build --platform linux/amd64 --load -t openalex/go-etl:0.1.0 go-etl
   docker buildx build --platform linux/amd64 --load -t openalex/python-report:0.1.0 py-analysis
   docker pull --platform linux/amd64 clickhouse/clickhouse-server:26.9.40.9
   python distribution/build_image_bundle.py --output dist/staging --platform linux/amd64 --go-image openalex/go-etl:0.1.0 --python-image openalex/python-report:0.1.0
   ```

2. Для выпуска на `linux/arm64` повторите этот блок с `--platform linux/arm64`. Сохраняйте образы каждой платформы вызовом `build_image_bundle.py` сразу после её сборки. Каждый комплект попадёт в свой подкаталог `dist/staging/images/`.

3. Соберите ZIP после подготовки всех нужных платформ. Выберите один вариант команды.

   Для запуска штатного `remote` без ручного ввода задайте пароль пользователя `report_reader_geo` в переменной сборки `OPENALEX_DEFAULT_REMOTE_READER_PASSWORD` и выполните:

   ```sh
   python distribution/build_release.py --images dist/staging/images --output dist/OpenAlex-MVP.zip --embed-remote-reader
   ```

   Для выпуска с отдельной выдачей пароля выполните:

   ```sh
   python distribution/build_release.py --images dist/staging/images --output dist/OpenAlex-MVP.zip
   ```

   Сборщик проверит подготовленные образы и добавит в ZIP общий `schema.sql` из корня репозитория, пресеты и пользовательский README. Встроенный пароль становится доступен получателям архива, поэтому используйте только пароль штатного читателя.

4. Проверьте запуск финального ZIP в чистом `local` и в штатном `remote`. В обоих режимах откройте созданный отчёт из `results/` и проверьте пять вкладок, дату снимка и версию данных. Укажите проверенные платформы в описании выпуска и прикрепите ZIP к релизу в GitHub Releases.

## Запуск из клона

После подготовки образов из шага 1 задайте `OPENALEX_GO_IMAGE=openalex/go-etl:0.1.0` в окружении, если запускаете `local`. Перейдите в `distribution/` и запустите лаунчер для своей ОС. Для `remote` достаточно подготовленного Python-образа и пароля чтения в `CLICKHOUSE_REPORT_READER_GEO_PASSWORD`.

## Тест упаковки

Из каталога `distribution/` выполните `python -m unittest discover -s tests -v`.

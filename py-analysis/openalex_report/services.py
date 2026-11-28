from clickhouse_driver import Client


def clickhouse_client(settings: dict, role: str) -> Client:
    credentials = settings.get(role) or {}
    access = ("Доступ для пересчёта не настроен." if role == "writer"
              else "Не удалось прочитать состояние ClickHouse. Проверьте доступ для чтения.")
    if not credentials.get("user"):
        raise ValueError(f"{access} Имя пользователя отсутствует.")
    if not credentials.get("password"):
        binding = credentials.get("password_env")
        if binding:
            raise ValueError(f"{access} Переменная {binding} не задана.")
        raise ValueError(f"{access} Укажите имя переменной с паролем.")
    if not settings.get("host") or not settings.get("database") or not settings.get("port"):
        raise ValueError(f"{access} Укажите адрес, порт и имя базы.")
    return Client(
        host=settings["host"],
        port=settings["port"],
        database=settings["database"],
        secure=settings["secure"],
        verify=settings["verify"],
        ca_certs=settings.get("ca_certs"),
        connect_timeout=settings["timeout_seconds"],
        send_receive_timeout=settings.get("query_timeout_seconds", 300),
        disable_reconnect=role == "writer",
        settings={"use_query_cache": 0, "async_insert": 0, "optimize_move_to_prewhere_if_final": 0},
        user=credentials["user"], password=credentials["password"],
    )

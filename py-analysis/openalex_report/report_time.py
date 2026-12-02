import os
import re
from datetime import datetime, timedelta, timezone

from pytz import UnknownTimeZoneError, timezone as iana_timezone
from tzlocal.windows_tz import tz_names


def local_time(value: datetime | None = None) -> datetime:
    if value is None:
        value = datetime.now(timezone.utc)
    elif value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)

    name = os.environ.get("OPENALEX_HOST_TIMEZONE", "")
    if name:
        try:
            return value.astimezone(iana_timezone(tz_names.get(name, name)))
        except UnknownTimeZoneError:
            pass

    offset = re.fullmatch(r"([+-])([01]\d|2[0-3])([0-5]\d)", os.environ.get("OPENALEX_HOST_UTC_OFFSET", ""))
    if offset:
        sign, hours, minutes = offset.groups()
        delta = timedelta(hours=int(hours), minutes=int(minutes))
        return value.astimezone(timezone(-delta if sign == "-" else delta))
    return value.astimezone()

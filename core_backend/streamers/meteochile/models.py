from __future__ import annotations

import re
import unicodedata
from datetime import UTC, datetime
from typing import Any, cast

from pydantic import BaseModel, ConfigDict, model_validator


class MeteoChilePayload(BaseModel):
    """Top-level response returned by ``getDatosRecientesRedEma``."""

    datosEstaciones: list[Any]
    model_config = ConfigDict(extra="allow")

    @model_validator(mode="before")
    @classmethod
    def validate_response(cls, value: Any) -> Any:
        if not isinstance(value, dict):
            raise ValueError("MeteoChile response must be an object")
        if "mensaje" in value:
            raise ValueError("MeteoChile response contains mensaje")
        if "datosEstaciones" not in value:
            raise ValueError("MeteoChile response lacks datosEstaciones")
        if not isinstance(value["datosEstaciones"], list):
            raise ValueError("datosEstaciones must be a list")
        return cast(dict[str, Any], value)


class MeteoChileStation(BaseModel):
    """Permissive source station model; malformed records are skipped later."""

    codigoNacional: Any | None = None
    codigoOMM: Any | None = None
    codigoOACI: Any | None = None
    nombreEstacion: Any | None = None
    latitud: Any | None = None
    longitud: Any | None = None
    altura: Any | None = None
    datos: Any = None
    model_config = ConfigDict(extra="allow")


class Observation(BaseModel):
    station_code: str
    wmo_code: str
    icao_code: str
    station_name: str
    latitude: float
    longitude: float
    altitude: float
    observed_at: datetime
    poll_at: datetime

    temperature: float
    temperature_valid: bool
    temperature_2m: float
    temperature_2m_valid: bool
    temperature_10m: float
    temperature_10m_valid: bool
    temperature_30m: float
    temperature_30m_valid: bool
    dew_point: float
    dew_point_valid: bool
    temperature_min_12h: float
    temperature_min_12h_valid: bool
    temperature_max_12h: float
    temperature_max_12h_valid: bool
    relative_humidity: float
    relative_humidity_valid: bool
    global_radiation: float
    global_radiation_valid: bool
    station_pressure: float
    station_pressure_valid: bool
    sea_level_pressure: float
    sea_level_pressure_valid: bool
    standard_level_pressure: float
    standard_level_pressure_valid: bool
    precipitation_1m: float
    precipitation_1m_valid: bool
    precipitation_6h: float
    precipitation_6h_valid: bool
    precipitation_24h: float
    precipitation_24h_valid: bool
    wind_direction: float
    wind_direction_valid: bool
    wind_speed: float
    wind_speed_valid: bool
    wind_direction_avg_2m: float
    wind_direction_avg_2m_valid: bool
    wind_speed_avg_2m: float
    wind_speed_avg_2m_valid: bool
    wind_direction_avg_10m: float
    wind_direction_avg_10m_valid: bool
    wind_speed_avg_10m: float
    wind_speed_avg_10m_valid: bool
    wind_direction_max_2m: float
    wind_direction_max_2m_valid: bool
    wind_speed_max_2m: float
    wind_speed_max_2m_valid: bool
    wind_direction_max_10m: float
    wind_direction_max_10m_valid: bool
    wind_speed_max_10m: float
    wind_speed_max_10m_valid: bool


_NUMBER_PREFIX = re.compile(r"^\s*([+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?)\s*(.*?)\s*$")


def _unit_key(value: str) -> str:
    normalized = unicodedata.normalize("NFKC", value).strip().lower()
    normalized = normalized.replace("º", "°").replace("^", "")
    return re.sub(r"\s+", "", normalized)


_UNIT_ALIASES: dict[str, frozenset[str]] = {
    "c": frozenset({"°c", "c"}),
    "%": frozenset({"%"}),
    "w/m2": frozenset({"w/m²", "w/m2", "w·m-2", "wm-2", "watt/m2"}),
    "hpa": frozenset({"hpa", "hpas", "hpas."}),
    "mm": frozenset({"mm"}),
    "degrees": frozenset({"°", "deg", "degree", "degrees"}),
    "kt": frozenset({"kt", "kts", "knot", "knots"}),
}


def parse_metric(value: Any, expected_unit: str) -> tuple[float, bool]:
    """Parse one source metric, retaining validity separately from its value."""

    if value is None or isinstance(value, bool):
        return 0.0, False

    supplied_unit: str | None = None
    if isinstance(value, dict):
        value_dict = cast(dict[str, Any], value)
        supplied_unit = _first(value_dict, "unidad", "unit", "unidade")
        value = _first(value_dict, "valor", "value", "dato", "reading")
        if value is None:
            return 0.0, False

    if isinstance(value, (int, float)):
        number = float(value)
        if supplied_unit is not None and not _unit_matches(supplied_unit, expected_unit):
            return 0.0, False
        return (number, True) if number == number else (0.0, False)

    if not isinstance(value, str):
        return 0.0, False

    match = _NUMBER_PREFIX.match(value)
    if match is None:
        return 0.0, False
    try:
        number = float(match.group(1))
    except ValueError:
        return 0.0, False

    suffix = supplied_unit if supplied_unit is not None else match.group(2)
    if not _unit_matches(suffix, expected_unit) or number != number:
        return 0.0, False
    return number, True


def _unit_matches(supplied: str, expected: str) -> bool:
    aliases = _UNIT_ALIASES.get(expected, frozenset({expected}))
    return _unit_key(supplied) in aliases


def _first(mapping: dict[str, Any], *names: str) -> Any:
    normalized = {_field_key(key): value for key, value in mapping.items()}
    for name in names:
        key = normalized.get(_field_key(name))
        if key is not None:
            return key
    return None


def _field_key(value: str) -> str:
    value = unicodedata.normalize("NFKD", value)
    value = "".join(char for char in value if not unicodedata.combining(char))
    return re.sub(r"[^a-z0-9]", "", value.lower())


METRICS: tuple[tuple[str, tuple[str, ...], str], ...] = (
    ("temperature", ("temperatura",), "c"),
    ("temperature_2m", ("temperatura02Mts", "temperatura2m", "temperatura_2m"), "c"),
    ("temperature_10m", ("temperatura10Mts", "temperatura10m", "temperatura_10m"), "c"),
    ("temperature_30m", ("temperatura30Mts", "temperatura30m", "temperatura_30m"), "c"),
    ("dew_point", ("puntoDeRocio", "puntoRocio", "punto_de_rocio", "dewPoint"), "c"),
    (
        "temperature_min_12h",
        ("temperaturaMinima12Horas", "temperaturaMinima12h", "temperatura_min_12h"),
        "c",
    ),
    (
        "temperature_max_12h",
        ("temperaturaMaxima12Horas", "temperaturaMaxima12h", "temperatura_max_12h"),
        "c",
    ),
    ("relative_humidity", ("humedadRelativa", "relative_humidity"), "%"),
    ("global_radiation", ("radiacionGlobalInst", "radiacionGlobal", "global_radiation"), "w/m2"),
    ("station_pressure", ("presionEstacion", "station_pressure"), "hpa"),
    ("sea_level_pressure", ("presionNivelDelMar", "presionNivelMar", "sea_level_pressure"), "hpa"),
    ("standard_level_pressure", ("presionNivelEstandar", "standard_level_pressure"), "hpa"),
    ("precipitation_1m", ("aguaCaidaDelMinuto", "precipitacion1m", "precipitacion_1m"), "mm"),
    ("precipitation_6h", ("aguaCaida6Horas", "precipitacion6h", "precipitacion_6h"), "mm"),
    ("precipitation_24h", ("aguaCaida24Horas", "precipitacion24h", "precipitacion_24h"), "mm"),
    ("wind_direction", ("direccionDelViento", "direccionViento", "wind_direction"), "degrees"),
    ("wind_speed", ("fuerzaDelViento", "velocidadViento", "wind_speed"), "kt"),
    (
        "wind_direction_avg_2m",
        (
            "direccionDelVientoPromedio2Minutos",
            "direccionDelVientoPromedio02Mts",
            "direccionDelVientoPromedio2Mts",
            "direccionVientoPromedio2m",
            "wind_direction_avg_2m",
        ),
        "degrees",
    ),
    (
        "wind_speed_avg_2m",
        (
            "fuerzaDelVientoPromedio2Minutos",
            "fuerzaDelVientoPromedio02Mts",
            "fuerzaDelVientoPromedio2Mts",
            "velocidadVientoPromedio2m",
            "wind_speed_avg_2m",
        ),
        "kt",
    ),
    (
        "wind_direction_avg_10m",
        (
            "direccionDelVientoPromedio10Minutos",
            "direccionDelVientoPromedio10Mts",
            "direccionVientoPromedio10m",
            "wind_direction_avg_10m",
        ),
        "degrees",
    ),
    (
        "wind_speed_avg_10m",
        (
            "fuerzaDelVientoPromedio10Minutos",
            "fuerzaDelVientoPromedio10Mts",
            "velocidadVientoPromedio10m",
            "wind_speed_avg_10m",
        ),
        "kt",
    ),
    (
        "wind_direction_max_2m",
        (
            "direccionDelViento02MinutosMax",
            "direccionDelViento02MtsMax",
            "direccionDelVientoMax02Mts",
            "direccionVientoMaxima2m",
            "wind_direction_max_2m",
        ),
        "degrees",
    ),
    (
        "wind_speed_max_2m",
        (
            "fuerzaDelViento02MinutosMax",
            "fuerzaDelViento02MtsMax",
            "fuerzaDelVientoMax02Mts",
            "velocidadVientoMaxima2m",
            "wind_speed_max_2m",
        ),
        "kt",
    ),
    (
        "wind_direction_max_10m",
        (
            "direccionDelViento10MinutosMax",
            "direccionDelViento10MtsMax",
            "direccionDelVientoMax10Mts",
            "direccionVientoMaxima10m",
            "wind_direction_max_10m",
        ),
        "degrees",
    ),
    (
        "wind_speed_max_10m",
        (
            "fuerzaDelViento10MinutosMax",
            "fuerzaDelViento10MtsMax",
            "fuerzaDelVientoMax10Mts",
            "velocidadVientoMaxima10m",
            "wind_speed_max_10m",
        ),
        "kt",
    ),
)


_STATION_KEYS: dict[str, tuple[str, ...]] = {
    "station_code": ("codigoNacional", "codigo_nacional", "station_code"),
    "wmo_code": ("codigoOMM", "codigoWmo", "codigoWMO", "wmo_code", "wmo"),
    "icao_code": ("codigoOACI", "codigoOaci", "icao_code", "icao"),
    "station_name": ("nombreEstacion", "nombre", "station_name"),
    "latitude": ("latitud", "latitude"),
    "longitude": ("longitud", "longitude"),
    "altitude": ("altura", "altitud", "elevacion", "altitude"),
}


def _timestamp(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value.astimezone(UTC) if value.tzinfo else value.replace(tzinfo=UTC)
    if not isinstance(value, str):
        return None
    try:
        return datetime.strptime(value.strip(), "%Y-%m-%d %H:%M:%S").replace(tzinfo=UTC)
    except ValueError:
        return None


def _metadata_value(mapping: dict[str, Any], name: str) -> Any:
    return _first(mapping, *_STATION_KEYS[name])


def _code(value: Any) -> str:
    if value is None:
        return ""
    return str(value).strip()


def _metadata_float(value: Any) -> float:
    if isinstance(value, bool) or value is None:
        raise ValueError("missing station metadata")
    parsed = float(str(value).strip())
    if parsed != parsed:
        raise ValueError("invalid station metadata")
    return parsed


def _records(station: dict[str, Any]) -> list[dict[str, Any]]:
    values = _first(station, "datos", "observaciones", "datosRecientes", "datosEstacion", "data")
    if isinstance(values, dict):
        values = [cast(dict[str, Any], values)]
    if isinstance(values, list):
        values_list = cast(list[Any], values)
        return [cast(dict[str, Any], value) for value in values_list if isinstance(value, dict)]
    return [station] if _first(station, "momento") is not None else []


def _merged_station(station: dict[str, Any]) -> dict[str, Any]:
    nested = _first(station, "estacion", "informacionEstacion", "station")
    if isinstance(nested, dict):
        return {**nested, **station}
    return station


def normalize_payload(
    payload: MeteoChilePayload | dict[str, Any], poll_at: datetime | None = None
) -> list[Observation]:
    """Validate and normalize source records; invalid station records are omitted."""

    parsed = payload if isinstance(payload, MeteoChilePayload) else MeteoChilePayload.model_validate(payload)
    shared_poll_at = poll_at if poll_at is not None else datetime.now(UTC)
    observations: list[Observation] = []
    for raw_station in parsed.datosEstaciones:
        if not isinstance(raw_station, dict):
            continue
        station = _merged_station(cast(dict[str, Any], raw_station))
        station_model = MeteoChileStation.model_validate(station)
        for raw_record in _records(station_model.model_dump(mode="python")):
            record_data = dict(station)
            nested_record = _first(raw_record, "observacion", "observation", "dato")
            if isinstance(nested_record, dict):
                record_data.update(cast(dict[str, Any], nested_record))
            record_data.update(raw_record)
            station_code = _code(_metadata_value(record_data, "station_code"))
            observed_at = _timestamp(_first(record_data, "momento", "observed_at", "timestamp"))
            if not station_code or observed_at is None:
                continue
            try:
                metadata = {
                    "station_code": station_code,
                    "wmo_code": _code(_metadata_value(record_data, "wmo_code")),
                    "icao_code": _code(_metadata_value(record_data, "icao_code")),
                    "station_name": _code(_metadata_value(record_data, "station_name")),
                    "latitude": _metadata_float(_metadata_value(record_data, "latitude")),
                    "longitude": _metadata_float(_metadata_value(record_data, "longitude")),
                    "altitude": _metadata_float(_metadata_value(record_data, "altitude")),
                    "observed_at": observed_at,
                    "poll_at": shared_poll_at,
                }
            except (TypeError, ValueError):
                continue
            values: dict[str, Any] = dict(metadata)
            for name, aliases, unit in METRICS:
                value, valid = parse_metric(_first(record_data, *aliases), unit)
                values[name] = value
                values[f"{name}_valid"] = valid
            observations.append(Observation.model_validate(values))
    return observations

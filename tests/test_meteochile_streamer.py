import copy
import json
from pathlib import Path
from typing import Any
from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import MagicMock, patch

from pydantic import ValidationError

from core_backend.streamers.meteochile.models import normalize_payload
from core_backend.streamers.meteochile.streamer import MeteoChileStreamer

FIXTURE_PATH = Path(__file__).parent / "fixtures" / "meteochile_payload.json"
with FIXTURE_PATH.open(encoding="utf-8") as fixture_file:
    OFFICIAL_PAYLOAD: dict[str, Any] = json.load(fixture_file)


def observations_at(*moments: str, station_code: str = "330020") -> list[Any]:
    payload = copy.deepcopy(OFFICIAL_PAYLOAD)
    station = payload["datosEstaciones"][0]
    station["estacion"]["codigoNacional"] = station_code
    station["datos"] = [{**station["datos"][0], "momento": moment} for moment in moments]
    return normalize_payload(payload)


class MeteoChileNormalizationTests(TestCase):
    def test_official_payload_normalizes_documented_metrics_and_units(self) -> None:
        observations = normalize_payload(OFFICIAL_PAYLOAD)

        self.assertEqual(len(observations), 1)
        observation = observations[0]
        self.assertEqual(observation.station_code, "330020")
        self.assertEqual(observation.wmo_code, "85574")
        self.assertEqual(observation.icao_code, "SCEL")
        self.assertEqual(observation.station_name, "Quinta Normal")
        self.assertEqual(observation.observed_at.isoformat(), "2026-07-30T12:00:00+00:00")

        expected_values = {
            "temperature": 18.4,
            "temperature_2m": 19.1,
            "temperature_10m": 20.3,
            "temperature_30m": 21.2,
            "dew_point": 10.7,
            "temperature_min_12h": 7.5,
            "temperature_max_12h": 22.8,
            "relative_humidity": 58.0,
            "global_radiation": 345.0,
            "station_pressure": 956.4,
            "sea_level_pressure": 1013.2,
            "standard_level_pressure": 1013.0,
            "precipitation_1m": 0.0,
            "precipitation_6h": 1.2,
            "precipitation_24h": 4.8,
            "wind_direction": 180.0,
            "wind_speed": 12.0,
            "wind_direction_avg_2m": 175.0,
            "wind_speed_avg_2m": 10.0,
            "wind_direction_avg_10m": 170.0,
            "wind_speed_avg_10m": 11.0,
            "wind_direction_max_2m": 225.0,
            "wind_speed_max_2m": 18.0,
            "wind_direction_max_10m": 230.0,
            "wind_speed_max_10m": 20.0,
        }
        for name, expected in expected_values.items():
            self.assertAlmostEqual(getattr(observation, name), expected)
            self.assertTrue(getattr(observation, f"{name}_valid"))

    def test_null_and_wrong_unit_metrics_are_invalid_but_zero_is_valid(self) -> None:
        payload = copy.deepcopy(OFFICIAL_PAYLOAD)
        record = payload["datosEstaciones"][0]["datos"][0]
        record["temperatura"] = None
        record["humedadRelativa"] = "58 °C"
        record["presionEstacion"] = {"valor": "956.4", "unidad": "mm"}
        record["precipitacion1m"] = "0 mm"

        observation = normalize_payload(payload)[0]

        self.assertEqual((observation.temperature, observation.temperature_valid), (0.0, False))
        self.assertEqual((observation.relative_humidity, observation.relative_humidity_valid), (0.0, False))
        self.assertEqual((observation.station_pressure, observation.station_pressure_valid), (0.0, False))
        self.assertEqual((observation.precipitation_1m, observation.precipitation_1m_valid), (0.0, True))


class MeteoChileSourceContractTests(IsolatedAsyncioTestCase):
    async def test_mensaje_is_rejected_even_when_http_status_is_200(self) -> None:
        response = MagicMock()
        response.status = 200
        response.read.return_value = json.dumps({"mensaje": "token inválido"}).encode("utf-8")
        response.__enter__.return_value = response

        streamer = MeteoChileStreamer(MagicMock(), MagicMock(), "user", "token")
        with (
            patch(
                "core_backend.streamers.meteochile.streamer.urllib.request.urlopen",
                return_value=response,
            ) as urlopen,
            self.assertRaises(ValidationError),
        ):
            await streamer.fetch_payload()

        urlopen.assert_called_once()


class MeteoChileWatermarkTests(TestCase):
    def setUp(self) -> None:
        self.streamer = MeteoChileStreamer(MagicMock(), MagicMock(), "user", "token")

    def test_startup_baseline_and_repeated_overlap_send_no_events(self) -> None:
        baseline = observations_at("2026-07-30 12:00:00", "2026-07-30 12:05:00")

        with patch.object(self.streamer, "_send_observation") as send_observation:
            self.streamer.process_observations(baseline, 7)
            self.streamer.process_observations(baseline, 7)

        send_observation.assert_not_called()

    def test_later_timestamp_sends_once_equal_and_older_are_ignored(self) -> None:
        self.streamer.process_observations(observations_at("2026-07-30 12:00:00"), 7)

        with patch.object(self.streamer, "_send_observation") as send_observation:
            self.streamer.process_observations(observations_at("2026-07-30 12:05:00"), 7)
            self.streamer.process_observations(observations_at("2026-07-30 12:05:00"), 7)
            self.streamer.process_observations(observations_at("2026-07-30 11:55:00"), 7)

        send_observation.assert_called_once()
        self.assertEqual(send_observation.call_args.args[0].observed_at.isoformat(), "2026-07-30T12:05:00+00:00")

    def test_new_station_is_baselined_without_backfill(self) -> None:
        self.streamer.process_observations(observations_at("2026-07-30 12:00:00"), 7)

        with patch.object(self.streamer, "_send_observation") as send_observation:
            self.streamer.process_observations(
                observations_at("2026-07-30 11:00:00", "2026-07-30 11:05:00", station_code="330021"),
                7,
            )
            send_observation.assert_not_called()
            self.streamer.process_observations(observations_at("2026-07-30 11:05:00", station_code="330021"), 7)
            self.streamer.process_observations(observations_at("2026-07-30 11:10:00", station_code="330021"), 7)

        send_observation.assert_called_once()

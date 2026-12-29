import copy
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import MagicMock, patch

import pycer
from pydantic import ValidationError

from core_backend.streamers.meteochile.models import normalize_payload
from core_backend.streamers.meteochile.streamer import MeteoChileStreamer

FIXTURE_PATH = Path(__file__).parent / "fixtures" / "meteochile_payload.json"
with FIXTURE_PATH.open(encoding="utf-8") as fixture_file:
    OFFICIAL_PAYLOAD: dict[str, Any] = json.load(fixture_file)


def observations_at(
    *moments: str,
    station_code: str = "330020",
    poll_at: datetime | None = None,
) -> list[Any]:
    payload = copy.deepcopy(OFFICIAL_PAYLOAD)
    station = payload["datosEstaciones"][0]
    station["estacion"]["codigoNacional"] = station_code
    station["datos"] = [{**station["datos"][0], "momento": moment} for moment in moments]
    return normalize_payload(payload, poll_at)


class MeteoChileNormalizationTests(TestCase):
    def test_official_payload_normalizes_documented_metrics_and_units(self) -> None:
        poll_at = datetime(2026, 7, 30, 13, 0, tzinfo=UTC)
        observations = normalize_payload(OFFICIAL_PAYLOAD, poll_at)

        self.assertEqual(len(observations), 1)
        observation = observations[0]
        self.assertEqual(observation.station_code, "330020")
        self.assertEqual(observation.wmo_code, "85574")
        self.assertEqual(observation.icao_code, "SCEL")
        self.assertEqual(observation.station_name, "Quinta Normal")
        self.assertEqual(observation.observed_at.isoformat(), "2026-07-30T12:00:00+00:00")
        self.assertEqual(observation.poll_at, poll_at)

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

    def test_all_records_in_payload_share_poll_time(self) -> None:
        poll_at = datetime(2026, 7, 30, 13, 0, tzinfo=UTC)
        payload = copy.deepcopy(OFFICIAL_PAYLOAD)
        record = payload["datosEstaciones"][0]["datos"][0]
        payload["datosEstaciones"][0]["datos"].append({**record, "momento": "2026-07-30 12:05:00"})

        observations = normalize_payload(payload, poll_at)

        self.assertEqual(len(observations), 2)
        self.assertEqual({observation.poll_at for observation in observations}, {poll_at})

    def test_null_and_wrong_unit_metrics_are_invalid_but_zero_is_valid(self) -> None:
        payload = copy.deepcopy(OFFICIAL_PAYLOAD)
        record = payload["datosEstaciones"][0]["datos"][0]
        record["temperatura"] = None
        record["humedadRelativa"] = "58 °C"
        record["presionEstacion"] = {"valor": "956.4", "unidad": "mm"}
        record["aguaCaidaDelMinuto"] = "0 mm"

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
        self.streamer.process_observations(
            observations_at("2026-07-30 12:00:00", poll_at=datetime(2026, 7, 30, 13, 0, tzinfo=UTC)),
            7,
        )

        with patch.object(self.streamer, "_send_observation") as send_observation:
            self.streamer.process_observations(
                observations_at("2026-07-30 12:05:00", poll_at=datetime(2026, 7, 30, 13, 1, tzinfo=UTC)),
                7,
            )
            self.streamer.process_observations(
                observations_at("2026-07-30 12:05:00", poll_at=datetime(2026, 7, 30, 13, 2, tzinfo=UTC)),
                7,
            )
            self.streamer.process_observations(
                observations_at("2026-07-30 11:55:00", poll_at=datetime(2026, 7, 30, 13, 3, tzinfo=UTC)),
                7,
            )

        send_observation.assert_called_once()
        self.assertEqual(send_observation.call_args.args[0].observed_at.isoformat(), "2026-07-30T12:05:00+00:00")

    def test_observations_are_sent_in_global_observed_time_order(self) -> None:
        self.streamer.process_observations(
            observations_at("2026-07-30 12:00:00", station_code="330020")
            + observations_at("2026-07-30 12:00:00", station_code="330021"),
            7,
        )

        with patch.object(self.streamer, "_send_observation") as send_observation:
            self.streamer.process_observations(
                observations_at("2026-07-30 12:10:00", station_code="330020")
                + observations_at("2026-07-30 12:05:00", station_code="330021"),
                7,
            )

        self.assertEqual(
            [call.args[0].observed_at.isoformat() for call in send_observation.call_args_list],
            ["2026-07-30T12:05:00+00:00", "2026-07-30T12:10:00+00:00"],
        )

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


class MeteoChileDeclarationTests(TestCase):
    def test_metric_validity_attributes_use_core_boolean_type(self) -> None:
        declaration = MeteoChileStreamer(MagicMock(), MagicMock(), "user", "token").stream_declaration

        self.assertIn("temperature_valid: boolean", declaration)
        self.assertNotRegex(declaration, r"_valid:\s*bool(?:\s|,|$)")

    def test_observed_and_poll_time_types_and_quarantine_are_declared(self) -> None:
        streamer = MeteoChileStreamer(MagicMock(), MagicMock(), "user", "token")

        declaration = streamer.stream_declaration
        self.assertIn("observed_at: primary_time", declaration)
        self.assertIn("poll_at: int", declaration)
        self.assertNotIn("observed_at: date", declaration)
        self.assertEqual(streamer.option_declaration, "CREATE QUARANTINE { FIXED_TIME 15 minutes {MeteoChile} }")

    def test_event_uses_observed_time_as_primary_and_preserves_poll_time_attribute(self) -> None:
        poll_at = datetime(2026, 7, 30, 13, 0, tzinfo=UTC)
        observation = normalize_payload(OFFICIAL_PAYLOAD, poll_at)[0]
        streamer = MeteoChileStreamer(MagicMock(), MagicMock(), "user", "token")
        streamer.event_name_to_unique_id["Observation"] = 7

        with patch("core_backend.streamers.meteochile.streamer.pycer.PyEvent", wraps=pycer.PyEvent) as py_event:
            event = streamer.create_event(observation)

        attributes = event.get_attributes_as_list()
        self.assertEqual(attributes[7], int(observation.observed_at.timestamp() * 1e9))
        self.assertEqual(attributes[8], int(poll_at.timestamp() * 1e9))
        self.assertIs(py_event.call_args.args[2], py_event.call_args.args[1][7])
        self.assertIsNot(py_event.call_args.args[2], py_event.call_args.args[1][8])

    def test_poll_time_is_monotonic(self) -> None:
        streamer = MeteoChileStreamer(MagicMock(), MagicMock(), "user", "token")

        with patch("core_backend.streamers.meteochile.streamer.datetime") as clock:
            clock.now.return_value = datetime(2026, 7, 30, 13, 0, tzinfo=UTC)
            first_poll_at = streamer.capture_poll_at()
            second_poll_at = streamer.capture_poll_at()

        self.assertEqual(first_poll_at, datetime(2026, 7, 30, 13, 0, tzinfo=UTC))
        self.assertGreater(second_poll_at, first_poll_at)

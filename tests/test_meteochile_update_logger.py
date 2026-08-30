import copy
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest import TestCase

from core_backend.streamers.meteochile.models import normalize_payload
from core_backend.streamers.meteochile.update_logger import UpdateLogger

FIXTURE_PATH = Path(__file__).parent / "fixtures" / "meteochile_payload.json"
with FIXTURE_PATH.open(encoding="utf-8") as fixture_file:
    OFFICIAL_PAYLOAD: dict[str, Any] = json.load(fixture_file)


def observations_at(*moments: str, station_code: str = "330020") -> list[Any]:
    payload = copy.deepcopy(OFFICIAL_PAYLOAD)
    station = payload["datosEstaciones"][0]
    station["estacion"]["codigoNacional"] = station_code
    station["datos"] = [{**station["datos"][0], "momento": moment} for moment in moments]
    return normalize_payload(payload)


class MeteoChileUpdateLoggerTests(TestCase):
    def setUp(self) -> None:
        self.detected_at = datetime(2026, 7, 30, 13, 0, tzinfo=UTC)
        self.update_logger = UpdateLogger(lambda: self.detected_at)

    def test_startup_baseline_is_silent_for_observations(self) -> None:
        with self.assertLogs("core_backend.streamers.meteochile.update_logger", level="INFO") as logs:
            self.update_logger.process_observations(observations_at("2026-07-30 12:00:00"))

        self.assertEqual([record.getMessage() for record in logs.records], ["MeteoChile baseline established: stations=1"])

    def test_strictly_newer_observation_is_logged(self) -> None:
        self.update_logger.process_observations(observations_at("2026-07-30 12:00:00"))

        with self.assertLogs("core_backend.streamers.meteochile.update_logger", level="INFO") as logs:
            self.update_logger.process_observations(observations_at("2026-07-30 12:05:00"))

        self.assertEqual(
            [record.getMessage() for record in logs.records],
            [
                "MeteoChile update: detected_at=2026-07-30T13:00:00Z station=330020 "
                "name=Quinta Normal observed_at=2026-07-30T12:05:00Z"
            ],
        )

    def test_duplicate_and_older_observations_are_silent(self) -> None:
        self.update_logger.process_observations(observations_at("2026-07-30 12:00:00"))
        self.update_logger.process_observations(observations_at("2026-07-30 12:05:00"))

        with self.assertNoLogs("core_backend.streamers.meteochile.update_logger", level="INFO"):
            self.update_logger.process_observations(
                observations_at("2026-07-30 12:05:00", "2026-07-30 11:55:00")
            )

    def test_new_station_is_logged_as_baseline_without_historical_records(self) -> None:
        self.update_logger.process_observations(observations_at("2026-07-30 12:00:00"))

        with self.assertLogs("core_backend.streamers.meteochile.update_logger", level="INFO") as logs:
            self.update_logger.process_observations(
                observations_at("2026-07-30 11:00:00", "2026-07-30 11:05:00", station_code="330021")
            )

        self.assertEqual(
            [record.getMessage() for record in logs.records],
            [
                "MeteoChile new station baseline: detected_at=2026-07-30T13:00:00Z station=330021 "
                "name=Quinta Normal observed_at=2026-07-30T11:05:00Z"
            ],
        )

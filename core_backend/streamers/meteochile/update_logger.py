from __future__ import annotations

import argparse
import asyncio
import logging
import os
from collections.abc import Callable
from datetime import UTC, datetime

from .models import Observation, normalize_payload
from .streamer import MeteoChileStreamer

logger = logging.getLogger(__name__)


def _positive_seconds(value: str) -> float:
    seconds = float(value)
    if seconds <= 0:
        raise argparse.ArgumentTypeError("interval must be positive")
    return seconds


def _utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def _format_utc(value: datetime) -> str:
    return _utc(value).isoformat().replace("+00:00", "Z")


class UpdateLogger:
    def __init__(self, clock: Callable[[], datetime] | None = None) -> None:
        self._clock = clock or (lambda: datetime.now(UTC))
        self._watermarks: dict[str, datetime] = {}
        self._baseline_complete = False

    def process_observations(self, observations: list[Observation]) -> None:
        grouped: dict[str, list[Observation]] = {}
        for observation in observations:
            grouped.setdefault(observation.station_code, []).append(observation)

        newest_by_station = {
            station_code: max(items, key=lambda item: item.observed_at) for station_code, items in grouped.items()
        }
        if not self._baseline_complete:
            self._watermarks = {
                station_code: observation.observed_at
                for station_code, observation in newest_by_station.items()
            }
            self._baseline_complete = True
            logger.info("MeteoChile baseline established: stations=%d", len(self._watermarks))
            return

        for station_code, station_observations in grouped.items():
            newest = newest_by_station[station_code]
            if station_code not in self._watermarks:
                self._watermarks[station_code] = newest.observed_at
                logger.info(
                    "MeteoChile new station baseline: detected_at=%s station=%s name=%s observed_at=%s",
                    _format_utc(self._clock()),
                    station_code,
                    newest.station_name,
                    _format_utc(newest.observed_at),
                )
                continue

            watermark = self._watermarks[station_code]
            for observation in sorted(station_observations, key=lambda item: item.observed_at):
                if observation.observed_at <= watermark:
                    continue
                watermark = observation.observed_at
                logger.info(
                    "MeteoChile update: detected_at=%s station=%s name=%s observed_at=%s",
                    _format_utc(self._clock()),
                    station_code,
                    observation.station_name,
                    _format_utc(observation.observed_at),
                )
            self._watermarks[station_code] = watermark


async def run(user: str, token: str, interval: float) -> None:
    streamer = MeteoChileStreamer(None, None, user, token)
    updates = UpdateLogger()
    while True:
        try:
            payload = await streamer.fetch_payload()
        except asyncio.CancelledError:
            raise
        except Exception as error:
            logger.warning("MeteoChile fetch failed: %s", type(error).__name__)
        else:
            try:
                observations = normalize_payload(payload, datetime.now(UTC))
            except asyncio.CancelledError:
                raise
            except Exception as error:
                logger.warning("MeteoChile normalization failed: %s", type(error).__name__)
            else:
                updates.process_observations(observations)
        await asyncio.sleep(interval)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Continuously log new MeteoChile observations.")
    parser.add_argument("--interval", type=_positive_seconds, default=60.0, help="poll interval in seconds")
    return parser


def main() -> None:
    args = _parser().parse_args()
    missing = [name for name in ("METEOCHILE_USER", "METEOCHILE_TOKEN") if not os.environ.get(name)]
    if missing:
        _parser().error(f"missing required environment variable(s): {', '.join(missing)}")

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        asyncio.run(run(os.environ["METEOCHILE_USER"], os.environ["METEOCHILE_TOKEN"], args.interval))
    except KeyboardInterrupt:
        return


if __name__ == "__main__":
    main()

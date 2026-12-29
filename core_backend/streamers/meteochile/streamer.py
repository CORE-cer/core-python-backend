from __future__ import annotations

import asyncio
import json
import logging
import time
import urllib.parse
import urllib.request
from datetime import UTC, datetime, timedelta
from typing import Any, override

import pycer

from ..abstract_streamer import AbstractStreamer
from .models import METRICS, MeteoChilePayload, Observation, normalize_payload

logger = logging.getLogger(__name__)

POLL_INTERVAL_SECONDS = 300
REQUEST_TIMEOUT_SECONDS = 30
SOURCE_WINDOW_SECONDS = 12 * 60 * 60


class MeteoChileStreamer(AbstractStreamer[Observation]):
    def __init__(self, py_client: Any, py_streamer: Any, user: str, token: str) -> None:
        super().__init__(py_client, py_streamer)
        self.user = user
        self.token = token
        self._watermarks: dict[str, datetime] = {}
        self._recent_keys: dict[tuple[str, datetime], datetime] = {}
        self._baseline_complete = False
        self._last_poll_at: datetime | None = None

    @property
    @override
    def name(self) -> str:
        return "MeteoChile"

    @property
    @override
    def stream_declaration(self) -> str:
        metric_declarations = ",\n".join(
            f"                {name}: double,\n                {name}_valid: boolean" for name, _, _ in METRICS
        )
        return f"""
        CREATE STREAM MeteoChile {{
            EVENT Observation {{
                station_code: string,
                wmo_code: string,
                icao_code: string,
                station_name: string,
                latitude: double,
                longitude: double,
                altitude: double,
                observed_at: primary_time,
                poll_at: int,
{metric_declarations}
            }}
        }}
        """

    @property
    @override
    def option_declaration(self) -> str | None:
        return "CREATE QUARANTINE { FIXED_TIME 15 minutes {MeteoChile} }"

    @override
    def parse_message_json(self, message: str) -> Observation | None:
        try:
            payload = MeteoChilePayload.model_validate_json(message)
            observations = normalize_payload(payload)
            return observations[0] if observations else None
        except Exception:
            return None

    @override
    def get_event_id_from_model(self, model: Observation) -> int:
        event_id = self.event_name_to_unique_id.get("Observation")
        assert event_id is not None, "Unique ID for event Observation not found"
        return event_id

    @override
    def create_event(self, model: Observation) -> Any:
        observed_at = pycer.PyIntValue(int(model.observed_at.timestamp() * 1e9))
        poll_at = pycer.PyIntValue(int(model.poll_at.timestamp() * 1e9))
        attributes: list[Any] = [
            pycer.PyStringValue(model.station_code),
            pycer.PyStringValue(model.wmo_code),
            pycer.PyStringValue(model.icao_code),
            pycer.PyStringValue(model.station_name),
            pycer.PyDoubleValue(model.latitude),
            pycer.PyDoubleValue(model.longitude),
            pycer.PyDoubleValue(model.altitude),
            observed_at,
            poll_at,
        ]
        for name, _, _ in METRICS:
            attributes.extend(
                (pycer.PyDoubleValue(getattr(model, name)), pycer.PyBoolValue(getattr(model, f"{name}_valid")))
            )
        return pycer.PyEvent(self.get_event_id_from_model(model), attributes, observed_at)

    async def setup_and_receive(self, stream_id: int) -> None:
        while True:
            try:
                payload = await self.fetch_payload()
                observations = normalize_payload(payload, self.capture_poll_at())
                self.process_observations(observations, stream_id)
            except asyncio.CancelledError:
                raise
            except Exception as error:
                logger.warning("MeteoChile poll failed: %s", type(error).__name__)
            await asyncio.sleep(POLL_INTERVAL_SECONDS)

    def capture_poll_at(self) -> datetime:
        poll_at = datetime.now(UTC)
        if self._last_poll_at is not None and poll_at <= self._last_poll_at:
            poll_at = self._last_poll_at + timedelta(microseconds=1)
        self._last_poll_at = poll_at
        return poll_at

    async def fetch_payload(self) -> MeteoChilePayload:
        query = urllib.parse.urlencode({"usuario": self.user, "token": self.token})
        url = f"https://climatologia.meteochile.gob.cl/application/servicios/getDatosRecientesRedEma?{query}"

        def request() -> MeteoChilePayload:
            request_object = urllib.request.Request(url, headers={"Accept": "application/json"})
            with urllib.request.urlopen(request_object, timeout=REQUEST_TIMEOUT_SECONDS) as response:
                body = response.read().decode("utf-8")
            return MeteoChilePayload.model_validate(json.loads(body))

        return await asyncio.to_thread(request)

    def process_observations(self, observations: list[Observation], stream_id: int) -> None:
        grouped: dict[str, list[Observation]] = {}
        for observation in observations:
            grouped.setdefault(observation.station_code, []).append(observation)

        newest_by_station = {
            station_code: max(items, key=lambda item: item.observed_at).observed_at
            for station_code, items in grouped.items()
        }
        self._evict_recent_keys(max((observation.observed_at for observation in observations), default=None))

        if not self._baseline_complete:
            self._watermarks.update(newest_by_station)
            self._baseline_complete = True
            return

        eligible: list[Observation] = []
        pending_watermarks = dict(self._watermarks)
        pending_keys = set(self._recent_keys)
        for station_code, station_observations in grouped.items():
            if station_code not in self._watermarks:
                self._watermarks[station_code] = newest_by_station[station_code]
                continue
            for observation in sorted(station_observations, key=lambda item: item.observed_at):
                key = (station_code, observation.observed_at)
                watermark = pending_watermarks[station_code]
                if observation.observed_at <= watermark or key in pending_keys:
                    continue
                eligible.append(observation)
                pending_watermarks[station_code] = observation.observed_at
                pending_keys.add(key)

        for observation in sorted(eligible, key=lambda item: item.observed_at):
            key = (observation.station_code, observation.observed_at)
            self._send_observation(observation, stream_id)
            self._watermarks[observation.station_code] = observation.observed_at
            self._recent_keys[key] = observation.observed_at

    def _evict_recent_keys(self, newest_observed_at: datetime | None) -> None:
        if newest_observed_at is None:
            return
        cutoff = newest_observed_at - timedelta(seconds=SOURCE_WINDOW_SECONDS + POLL_INTERVAL_SECONDS)
        for key, observed_at in tuple(self._recent_keys.items()):
            if observed_at < cutoff:
                del self._recent_keys[key]

    def _send_observation(self, observation: Observation, stream_id: int) -> None:
        event = self.create_event(observation)
        self.py_streamer.send_stream(stream_id, event)
        now = time.monotonic()
        self._event_count += 1
        self._last_event_time = now
        self._event_timestamps.append(now)
        if self._loop and self._event_queues:
            unique_id_to_name = {value: key for key, value in self.event_name_to_unique_id.items()}
            event_data = {
                "event_type": unique_id_to_name.get(event.get_event_type_id(), str(event.get_event_type_id())),
                "attributes": event.get_attributes_as_list(),
            }
            for queue in self._event_queues:
                self._loop.call_soon_threadsafe(queue.put_nowait, event_data)

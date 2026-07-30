# MeteoChile EMA streaming plan

## Goal

Consume MeteoChile `getDatosRecientesRedEma` in `core-python-backend` and emit new automatic-station observations into CORE through existing `pycer` stream path.

No CORE C++ or `/home/nicobuzeta/Documents/core/CORE` changes. Existing backend `CoreEngine`, query routes, and WebSocket result flow consume new stream automatically.

## Confirmed behavior

- Source: `https://climatologia.meteochile.gob.cl/application/servicios/getDatosRecientesRedEma`.
- Credentials: `usuario` and `token` query parameters, supplied from environment.
- Poll cadence: five minutes.
- First successful response after backend start emits nothing. It establishes per-station watermarks only.
- Later polls emit only observations later than each station watermark.
- No duplicate events from overlapping MeteoChile rolling windows during one backend process lifetime.
- Each MeteoChile metric is a separate numeric attribute in one station-observation event.
- Null or malformed metrics use `0.0` only as transport placeholder and a paired `*_valid: bool` flag set to `false`.
- No sentinel values such as `-9999`; valid zero values remain distinguishable from missing readings.

## Files

| File | Change |
| --- | --- |
| `core_backend/streamers/meteochile/__init__.py` | New package. |
| `core_backend/streamers/meteochile/models.py` | Pydantic source-payload models plus unit-string parser/normalizer. |
| `core_backend/streamers/meteochile/streamer.py` | `MeteoChileStreamer`, polling, watermarking, deduplication, and `PyEvent` creation. |
| `core_backend/app.py` | Build/register streamer only when both credentials are configured. |
| `README.md` | Document required environment variables and source attribution. |
| `tests/test_meteochile_streamer.py` | Small `unittest` coverage for normalization, startup baseline, overlap deduplication, and validity flags. |
| `Makefile` | Add focused `test` target running stdlib unittest discovery. |

Do not add an HTTP dependency. `urllib.request` runs in `asyncio.to_thread`, preserving FastAPI event-loop responsiveness.

## Configuration

Read configuration with `os.getenv` at app startup:

```text
METEOCHILE_USER=<registered account email>
METEOCHILE_TOKEN=<personal API key>
```

Rules:

1. Both absent: do not create MeteoChile streamer; log a warning that it is disabled.
2. Only one present: fail startup with clear configuration error.
3. Both present: instantiate streamer and include it in existing `streamers` list.
4. Never log full URL, token, or request parameters.

Optional constants local to `streamer.py`:

```text
POLL_INTERVAL_SECONDS = 300
REQUEST_TIMEOUT_SECONDS = 30
```

No generic settings framework or reusable polling abstraction.

## Source fetch and validation

`MeteoChileStreamer` subclasses `AbstractStreamer`, not `AbstractStreamerWebsocket`.

`setup_and_receive(stream_id)` loop:

1. Fetch HTTPS URL with `urllib.request.urlopen` in `asyncio.to_thread`; construct query using `urllib.parse.urlencode`.
2. Decode JSON and validate top-level response with Pydantic.
3. Reject a payload containing top-level `mensaje` or lacking `datosEstaciones`, even if HTTP status is 200.
4. Iterate station entries and timestamped observations.
5. Sleep five minutes after each completed poll. On network, JSON, validation, or source errors: log source-safe error and retry after five minutes.
6. Let task cancellation propagate immediately during shutdown.

Keep TLS certificate verification enabled. Do not copy MeteoChile documentation examples that disable TLS checks.

Input parsing rules:

- Parse `momento` as UTC using documented `YYYY-MM-DD HH:MM:SS` format; reject records with invalid timestamps.
- Require `codigoNacional` and valid `momento`; skip invalid records with log context excluding credentials.
- Parse MeteoChile numeric strings by extracting numeric prefix and validating documented unit suffix.
- `null`, blank, invalid number, or unexpected unit yields `(0.0, False)` for that metric; valid value yields `(value, True)`.
- Preserve source-station metadata: national, WMO, and ICAO codes; station name; latitude; longitude; altitude.
- Treat station metadata conversion failures as record-level errors, not a reason to fabricate an observation.

## CORE stream schema

Declare one stream named `MeteoChile` with one event named `Observation`.

Identity and station attributes:

```text
station_code: string
wmo_code: string
icao_code: string
station_name: string
latitude: double
longitude: double
altitude: double
observed_at: primary_time
```

Metrics, each declared as adjacent `double` and `bool` attributes:

```text
temperature / temperature_valid                         # °C, 1.5 m
temperature_2m / temperature_2m_valid                   # °C
temperature_10m / temperature_10m_valid                 # °C
temperature_30m / temperature_30m_valid                 # °C
dew_point / dew_point_valid                              # °C
temperature_min_12h / temperature_min_12h_valid          # °C
temperature_max_12h / temperature_max_12h_valid          # °C
relative_humidity / relative_humidity_valid              # %
global_radiation / global_radiation_valid                # W/m²
station_pressure / station_pressure_valid                # hPa
sea_level_pressure / sea_level_pressure_valid            # hPa
standard_level_pressure / standard_level_pressure_valid  # hPa
precipitation_1m / precipitation_1m_valid                # mm
precipitation_6h / precipitation_6h_valid                # mm
precipitation_24h / precipitation_24h_valid              # mm
wind_direction / wind_direction_valid                    # degrees
wind_speed / wind_speed_valid                            # kt
wind_direction_avg_2m / wind_direction_avg_2m_valid      # degrees
wind_speed_avg_2m / wind_speed_avg_2m_valid              # kt
wind_direction_avg_10m / wind_direction_avg_10m_valid    # degrees
wind_speed_avg_10m / wind_speed_avg_10m_valid            # kt
wind_direction_max_2m / wind_direction_max_2m_valid      # degrees
wind_speed_max_2m / wind_speed_max_2m_valid              # kt
wind_direction_max_10m / wind_direction_max_10m_valid    # degrees
wind_speed_max_10m / wind_speed_max_10m_valid            # kt
```

`create_event()` builds `PyStringValue`, `PyDoubleValue`, and `PyBoolValue` attributes in exact declaration order. It uses nanoseconds since Unix epoch for `PyIntValue(observed_at)` and passes same value as event primary time.

Example safe query predicate:

```sql
relative_humidity_valid == true AND relative_humidity > 90
```

All numeric predicates must pair metric with its validity field where missing values matter.

## Duplicate prevention and startup semantics

MeteoChile returns an overlapping rolling window. Prevent repeats before calling `send_stream`:

1. Group returned records by `station_code` and order their validated UTC timestamps.
2. Before first successful poll completes, set each station watermark to newest observed timestamp; emit no events.
3. On later polls, emit a record only when its timestamp is strictly greater than that station watermark.
4. Advance station watermark only after event is successfully sent.
5. Maintain a bounded in-memory recent-key set keyed by `(station_code, observed_at)` as defensive protection against duplicate entries within one payload. Evict keys older than the source's 12-hour window plus one polling interval.
6. A station first appearing after startup establishes its own watermark without backfilling history; its next newer observation emits.

Watermarks and recent keys are intentionally process-local. Backend and CORE are both in-memory today; on restart, first successful response seeds new watermarks and sends no historical records. This prevents startup replay without adding durable storage.

Consequence: corrections to an already-emitted timestamp are ignored. MeteoChile does not document correction/version fields, so a newer-only stream is the smallest deterministic contract.

## Failure and lifecycle behavior

- Stream declaration happens through existing `AbstractStreamer.start()` before first poll.
- `app.py` adds `MeteoChileStreamer` to same `streamers` list used by route stats and WebSocket event fan-out.
- First fetch failure does not mark baseline complete; next successful response still seeds watermarks and emits nothing.
- Poll failures do not erase watermarks.
- Existing outer `run_streamer` logs unrecoverable task failure. Poll loop handles expected source failures internally so one transient outage does not terminate stream.
- Existing stats mark low-frequency poller stale after 10 seconds. Do not change global stats behavior in this integration; event freshness appears once data emits, but this cosmetic mismatch is out of scope.

## Tests and verification

Add focused stdlib `unittest` tests with mocked fetch/send boundaries:

1. Valid source strings parse into expected numeric values and units.
2. `null` and malformed metric values produce `0.0` plus `False`; legitimate zero produces `0.0` plus `True`.
3. First valid payload creates station watermark but sends no event.
4. Repeated overlapping payload sends nothing twice.
5. Later timestamp for known station emits one event; earlier/equal timestamp does not.
6. New station arriving after baseline seeds its watermark without historical emission.
7. Source payload with `mensaje` is rejected despite HTTP 200.

Run:

```sh
make test
make check
```

Manual smoke test after credentials are supplied:

```sh
METEOCHILE_USER='...' METEOCHILE_TOKEN='...' uv run core-backend
```

Confirm declared `MeteoChile` stream appears at `GET /stream`, startup poll emits zero events, and a later observation produces one `Observation` event without repeated events on next poll.

## Out of scope

- Persistent checkpoints across deployments.
- Historical backfill before startup or for newly appearing stations.
- REST proxy endpoint or frontend work.
- Dynamic cadence/configuration framework.
- Rate-limit policy beyond five-minute polling and retry-after-interval; MeteoChile documents no rate limits.
- MeteoChile API-key rotation workflow.

## Source attribution

Expose MeteoChile / Dirección Meteorológica de Chile attribution in any future user-facing presentation of these records. Portal asks consumers to cite Dirección Meteorológica de Chile as source.

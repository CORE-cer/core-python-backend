# CORE Python Backend

FastAPI server replacing NestJS middleware.

## Requirements

- [uv](https://docs.astral.sh/uv/)

## Running

```sh
uv run core-backend
```

## MeteoChile

Set registered MeteoChile credentials to enable automatic-station observations:

```sh
METEOCHILE_USER='registered-account@example.com' \
METEOCHILE_TOKEN='personal-api-key' \
uv run core-backend
```

Or load them from an ignored `.env` file:

```sh
uv run --env-file .env core-backend
```

Data source: MeteoChile / Dirección Meteorológica de Chile.

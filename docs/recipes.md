# ༄ `streamable` recipes

## rate-limited API extract into data lakehouse

uses:
  - [`streamable`](https://github.com/ebonnal/streamable)
  - [`dlt`](https://github.com/dlt-hub/dlt)
  - [`httpx`](https://github.com/encode/httpx)
  - [`tenacity`](https://github.com/jd/tenacity)

A `stream` happens to be an expressive way to declare a `dlt.resource`:

```python
from datetime import timedelta
from http import HTTPStatus
from itertools import count
import dlt
import httpx
from httpx import Response, HTTPStatusError, TransportError
from dlt.destinations import filesystem
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_random_exponential
from streamable import stream

def not_found(e: HTTPStatusError) -> bool:
    return e.response.status_code == HTTPStatus.NOT_FOUND

retrying = retry(
    retry=retry_if_exception_type(TransportError),
    wait=wait_random_exponential(max=8),
    stop=stop_after_attempt(5),
    reraise=True,
)

@dlt.resource
def pokemons(http_client: httpx.Client, concurrency: int, per_second: int) -> stream[dict]:
    """Ingest Pokémons from the PokéAPI, retry network errors, stop on first 404."""
    return (
        stream(count(1))
        .map(lambda i: f"https://pokeapi.co/api/v2/pokemon-species/{i}")
        .throttle(per_second, per=timedelta(seconds=1))
        .map(retrying(http_client.get), concurrency=concurrency)
        .do(Response.raise_for_status)
        .catch(HTTPStatusError, where=not_found, stop=True)
        .map(Response.json)
        .observe("pokemons")
    )

# Write to a partitioned Delta Lake table, chunk by chunk on-the-fly.
with httpx.Client() as http_client:
    dlt.pipeline(
        pipeline_name="ingest_pokeapi",
        destination=filesystem("deltalake"),
        dataset_name="pokeapi",
    ).run(
        pokemons(http_client, concurrency=8, per_second=32),
        table_format="delta",
        write_disposition='merge',
        columns={
            "id": {"primary_key": True},
            "color__name": {"partition": True},
        },
    )
```

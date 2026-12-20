# elasticsearch-cdc — API contract

Every backend (`dotnet/`, `go/`, `python/`) exposes **exactly this API**, so the shared test UI
in [`web/`](web/) works with whichever one is running. If two backends give different answers
to the same request, one of them has a bug.

## Ports (fixed)

| What | Port | Notes |
|---|---|---|
| **Backend API** | **8080** | Every backend MUST listen on `http://localhost:8080`. Hard-code it as the default; don't pick a random or framework-default port (5000, 8000, 3000...). Only one backend runs at a time. |
| Test UI | 3000 | Static files, e.g. `python3 -m http.server 3000 --directory web`. |
| Postgres | 5432 | from `docker-compose.yml` |
| Elasticsearch | 9200 | from `docker-compose.yml` |

The UI reads the API address from [`web/config.js`](web/config.js) (`http://localhost:8080`).

## General rules

- JSON in and out, `Content-Type: application/json`, **camelCase** field names.
- **CORS:** the UI is served from another origin (port 3000, or `file://`), so every response,
  including errors and `OPTIONS` preflights, carries:
  ```
  Access-Control-Allow-Origin: *
  Access-Control-Allow-Methods: GET, POST, PUT, DELETE, OPTIONS
  Access-Control-Allow-Headers: Content-Type
  ```
- Errors: a 4xx/5xx status with body `{ "error": "human readable message" }`.
- **Writes go to Postgres only.** The API never writes to Elasticsearch: getting changes into ES
  is the CDC worker's job. That separation is what the UI lets you watch.
- **Search reads Elasticsearch only.** It never falls back to Postgres.

## Product

```json
{
  "id": 42,
  "name": "Laptop Pro 14",
  "description": "Thin aluminium laptop with a 14 inch display",
  "category": "computers",
  "price": 1899.00,
  "tags": ["laptop", "apple-silicon"],
  "updatedAt": "2026-12-20T05:50:33.444924Z"
}
```

| Field | Type | Rules |
|---|---|---|
| `id` | integer | assigned by Postgres; never sent on create |
| `name` | string | required, non-empty |
| `description` | string or null | optional |
| `category` | string | required, non-empty |
| `price` | number | required, `>= 0`, 2 decimals |
| `tags` | string[] | optional, defaults to `[]` |
| `updatedAt` | string (ISO 8601) | set by Postgres; never sent by the client |

## Endpoints

### `GET /health`
`200 {"status": "ok", "implementation": "dotnet"}`. `implementation` is `dotnet`, `go` or `python`;
the UI shows it so you always know which backend you're talking to.

### `GET /products`
`200` with an array of products from **Postgres**, ordered by `id` descending (newest first).

### `GET /products/{id}`
`200` product, or `404`.

### `POST /products`
Body: a product without `id`/`updatedAt`. `201` with the created product (including `id` and
`updatedAt`), or `400` on validation errors.

### `PUT /products/{id}`
Body: the full product without `id`/`updatedAt` (it replaces all editable fields).
`200` with the updated product, `400` on validation errors, `404` if it doesn't exist.

### `DELETE /products/{id}`
`204` with no body, or `404`.

### `GET /search?q={text}&size={n}`
Search-as-you-type over **Elasticsearch**. `size` defaults to 10, max 50. An empty `q` returns
`200` with no hits.

```json
{
  "query": "lap",
  "total": 3,
  "tookMs": 4,
  "hits": [
    {
      "id": 1,
      "score": 10.9,
      "product": { "...": "the product as stored in Elasticsearch, same shape as above" },
      "highlight": {
        "name.prefix": ["<em>Lap</em>top Pro 14"],
        "name.infix":  ["<em>Lap</em>top Pro 14"]
      }
    }
  ]
}
```

`highlight` keys are the Elasticsearch field that matched. The UI turns them into badges, so use
these field names:

| Key | Analyzer (index time) | Finds |
|---|---|---|
| `name.prefix` | `edge_ngram` tokenizer | words *starting with* the query: `lap` → **Lap**top |
| `name.infix` | `ngram` tokenizer | text *inside* words: `top` → Lap**top**, Desk**top** |
| `name` | standard (+ fuzzy query) | whole words, tolerating typos: `laptp` → **Laptop** |
| `description` | standard / edge n-gram | the description |

Highlight fragments are **plain text with only `<em>`…`</em>` tags added** (Elasticsearch's
default encoder). The UI HTML-escapes everything else, so don't pre-escape.

How you build the mapping and the query is up to each implementation. Write down your choices
(gram sizes, boosts, fuzziness) and why in the feature README's Learnings section.

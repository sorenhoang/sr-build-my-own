# elasticsearch-cdc · shared test UI

One static page for every backend. Left half writes to **Postgres** through the API; right half
searches **Elasticsearch** as you type. After each write it polls search and shows how long the
change took to arrive: that's your CDC latency, end to end.

No build step, no dependencies: `index.html`, `app.js`, `styles.css`, and `config.js`, which holds
the one setting, the API address **`http://localhost:8080`**. Every backend must listen there and
follow [`../api-spec.md`](../api-spec.md).

## Run

```bash
# 1. infra (from the feature folder)
docker compose up -d
# 2. one backend + its CDC worker, listening on :8080 (see dotnet/, go/ or python/ README)
# 3. the UI
python3 -m http.server 3000 --directory web
open http://localhost:3000
```

Opening `index.html` directly from disk also works, because the API allows any origin (CORS `*`).

## What to try

| Type | Expect | Why |
|---|---|---|
| `lap` | Laptop…, Gaming Laptop… with a **prefix** badge | edge n-grams index `la, lap, lapt…` |
| `top` | Lap**top**, Desk**top** with an **infix** badge | n-grams index every 3-letter slice |
| `laptp` | Laptop with a **word** badge | fuzzy match on the whole word (1 typo) |
| `cafe` | Café Mug | `asciifolding` strips the accent at index and search time |

Then edit a product name on the left and watch the sync line: stop the CDC worker and the same
edit never shows up; start it again and it catches up, because the replication slot remembered
where it stopped.

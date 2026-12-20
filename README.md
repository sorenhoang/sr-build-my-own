# build-my-own

Building real systems from scratch in **.NET**, **Go** and **Python** — to understand how they
work, and to learn each language by solving the same problem three ways.

Layout: `category/feature/language/`. Each feature has one shared spec and one shared
`docker-compose.yml`; each language folder is self-contained with its own build, README and tests.
See [CLAUDE.md](CLAUDE.md) for the rules.

Conventions:
- Every feature has its own README (goal, architecture, spec, milestones, learnings);
  every language folder has a README with run + test commands.
- Toolchains: **.NET 10** (`global.json`), **Go 1.27** (`go.mod`), **Python 3.14** (`.python-version`).
- Features that need a database use **PostgreSQL** unless a specific database is the point of the feature.

## Index

| Category | Feature | .NET | Go | Python |
|---|---|---|---|---|
| data-pipelines | [elasticsearch-cdc](data-pipelines/elasticsearch-cdc/) — stream Postgres changes into Elasticsearch via logical replication | — | — | — |

Status: `—` not started · `🚧 M<n>` in progress at milestone n · `✅` done

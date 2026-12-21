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

## Create a new project

Run from the language folder of a feature, e.g. `data-pipelines/elasticsearch-cdc/go`.
Replace `<category>/<feature>` (kebab-case) and `<Feature>` (PascalCase, .NET only).

**.NET 10** — solution + app + xUnit tests:
```sh
cd <category>/<feature>/dotnet
dotnet new sln -n <Feature>
dotnet new console -n <Feature> -o src/<Feature> -f net10.0
dotnet new xunit   -n <Feature>.Tests -o tests/<Feature>.Tests -f net10.0
dotnet sln add src/<Feature> tests/<Feature>.Tests
dotnet add tests/<Feature>.Tests reference src/<Feature>
dotnet test
```

**Go 1.27**:
```sh
cd <category>/<feature>/go
go mod init github.com/sorenhoang/sr-build-my-own/<category>/<feature>/go
go mod edit -go=1.27
go test ./...
```

**Python 3.14** (uv + pytest):
```sh
cd <category>/<feature>/python
uv init --lib --no-readme --name <feature>   # keeps the existing README
uv add --dev pytest
mkdir tests && uv run pytest
```

## Index

| Category | Feature | .NET | Go | Python |
|---|---|---|---|---|
| data-pipelines | [elasticsearch-cdc](data-pipelines/elasticsearch-cdc/) — stream Postgres changes into Elasticsearch via logical replication | 🚧 M6 | — | — |

Status: `—` not started · `🚧 M<n>` in progress at milestone n · `✅` done

# build-my-own

Learning monorepo: build real systems from scratch in **.NET, Go and Python** to understand
how they work and to learn each language. Understanding beats working code.

> This repo overrides the global Kotlin/Micronaut/Exposed rules — none of them apply here.
> TDD, intellectual honesty and "match the user's language" still apply.

## Structure (always follow)

```
category/ → feature/ → language/
```

```
build-my-own/
├── CLAUDE.md
├── README.md                    # index table: category | feature | dotnet | go | python
└── <category>/                  # e.g. data-pipelines, databases, networking, distributed-systems
    └── <feature>/               # e.g. elasticsearch-cdc
        ├── README.md            # what it is, shared spec, architecture, milestones, learnings
        ├── docs/                # design notes, diagrams
        ├── docker-compose.yml   # shared infra for ALL languages of this feature
        ├── api-spec.md          # (if the feature has an API) the contract every backend follows
        ├── web/                 # (optional) shared test UI, talks only to the api-spec
        ├── dotnet/
        ├── go/
        └── python/
```

## Rules

- **English only** for everything in the repo: code, identifiers, comments, READMEs, docs,
  commit messages, test names, log/error messages, seed data. (Chat replies still follow the
  language the user writes in; anything written into the project is English.)
- Category and feature folders are **kebab-case**.
- **Every feature has a README.md** with: goal (what + why build it), architecture, components,
  shared spec, milestones (simple → advanced), and a Learnings section. Every language folder
  has its own README (run, test, dependencies + why). The root README index links to each feature.
- Every language implementation of a feature solves the **same spec** (defined in the feature
  README) and runs against the **same docker-compose.yml**. Don't change the spec in one
  language only; change the feature README first, then the implementations.
- Each language folder is **self-contained**: its own build files (`.csproj`/`.sln`, `go.mod`,
  `pyproject.toml`), a README with run + test commands, and tests.
- **Idiomatic code per language.** Never port one language line by line into another.
  (Go: small interfaces, explicit errors, goroutines/channels. .NET: async/await, `IAsyncEnumerable`,
  records. Python: generators, dataclasses, type hints, asyncio only where it earns its place.)
- **Explain *why*** in comments and in the feature README's "Learnings" section. Comments that
  restate *what* the code does are noise; comments on protocol details, trade-offs and
  "this bit me" moments are the point.
- **Prefer the standard library.** Add a dependency only when building that part yourself
  isn't the point of the exercise — and record the reason in the language README.
- **Pinned toolchains** (bump all features together, in one commit):
  - .NET **10** (LTS) — root `global.json` (`rollForward: latestFeature`); projects target `net10.0`.
  - Go **1.27** — every `go.mod` declares `go 1.27`.
  - Python **3.14** — root `.python-version`; every `pyproject.toml` has `requires-python = ">=3.14"`.
- **Fixed ports.** A feature with an API defines it once in `api-spec.md`, and every language's
  backend implements it on the **same fixed port**, so the shared `web/` UI works with any of them
  unchanged. Backend API port is **8080** (CORS `*`); the test UI is served on **3000**. Never
  use a framework's default port (5000, 8000...) instead.
- **Default database is PostgreSQL.** Any feature that needs a database but isn't *about* a
  specific one uses Postgres (in the feature's docker-compose), for consistency across features.
  Use something else only when that database is the point (e.g. a MySQL binlog CDC feature,
  or a database built from scratch under `databases/`).
- Work milestone by milestone (see each feature README). Each milestone ends with passing tests.

## Workflow

### Adding a new feature
1. If the category isn't obvious, **ask the user** which category it belongs to (existing or new).
2. Create `<category>/<feature>/` with README (goal, spec, components, milestones, learnings),
   `docs/`, `docker-compose.yml` if infra is needed, and `dotnet/ go/ python/` placeholder READMEs.
3. **Update the root README index table.**

### Implementing a language
- Write tests first (red → green → refactor).
- Keep the language README current: prerequisites, run, test, dependencies + why.
- Update the root README status cell for that language.

### Status markers (root README)
`—` not started · `🚧 M<n>` in progress at milestone n · `✅` all milestones done

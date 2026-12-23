-- Shared by every language implementation. Runs once, on an empty data volume:
-- after editing, `docker compose down -v && docker compose up -d`.

create table products
(
    -- uuidv7() (Postgres 18+) is time-ordered, so "order by id desc" lists newest first,
    -- as api-spec.md requires. Backends always send their own v7 id; this default only
    -- serves the seed and manual SQL.
    id          uuid primary key default uuidv7(),
    -- NOT NULL alone still accepts '' and '   '; the checks mirror the domain rules so that
    -- every writer (three backends, psql) is held to them, not just the .NET entity.
    name        text not null check (btrim(name) <> ''),
    description text,
    category    text not null check (btrim(category) <> ''),
    price       numeric(12, 2) not null check (price >= 0),
    tags        text[] not null default '{}',
    created_at  timestamptz not null default now(),
    updated_at  timestamptz not null default now()
);

-- Replica identity stays DEFAULT (the primary key): a DELETE then carries the old id, which is
-- all the CDC needs to delete the Elasticsearch document. FULL would write the whole old row to
-- the WAL on every UPDATE/DELETE; try it in M7 to see what changes in the stream.
create publication cdc_pub for table products;

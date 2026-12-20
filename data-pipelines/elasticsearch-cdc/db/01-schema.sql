CREATE TABLE products
(
    id uuid primary key default gen_random_uuid(),
    name text not null,
    description text,
    price numeric(12,2),
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now()
);

ALTER TABLE products REPLICA IDENTITY FULL;
CREATE PUBLICATION es_cdc FOR TABLE products;


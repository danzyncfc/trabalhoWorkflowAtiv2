BEGIN;

CREATE SCHEMA IF NOT EXISTS marketplace;

CREATE TABLE IF NOT EXISTS marketplace.users (
    id integer PRIMARY KEY,
    username text NOT NULL
);

CREATE TABLE IF NOT EXISTS marketplace.products (
    id integer PRIMARY KEY,
    title text NOT NULL,
    category text NOT NULL,
    price numeric(12, 2) NOT NULL CHECK (price >= 0)
);

CREATE TABLE IF NOT EXISTS marketplace.carts (
    id integer PRIMARY KEY,
    user_id integer NOT NULL,
    cart_date timestamptz NOT NULL,
    items jsonb NOT NULL CHECK (jsonb_typeof(items) = 'array')
);

COMMIT;

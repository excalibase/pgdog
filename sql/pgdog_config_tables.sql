-- PgDog configuration tables
-- Run against your platform database to enable Postgres-backed config.
-- PgDog reads these tables when PGDOG_CONFIG_DATABASE_URL is set.

CREATE TABLE IF NOT EXISTS pgdog_databases (
    id BIGSERIAL PRIMARY KEY,
    name TEXT NOT NULL,           -- logical db name clients connect to
    host TEXT NOT NULL,           -- upstream Postgres host
    port INTEGER DEFAULT 5432,
    database_name TEXT DEFAULT 'app',
    role TEXT DEFAULT 'primary',  -- "primary" | "replica" | "auto"
    shard INTEGER DEFAULT 0,
    pool_size INTEGER,
    read_only BOOLEAN DEFAULT FALSE,
    active BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS pgdog_users (
    id BIGSERIAL PRIMARY KEY,
    name TEXT NOT NULL,
    database TEXT NOT NULL,       -- matches pgdog_databases.name
    password TEXT NOT NULL,
    pool_size INTEGER,
    active BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE(name, database)
);

CREATE INDEX IF NOT EXISTS idx_pgdog_databases_name ON pgdog_databases(name);
CREATE INDEX IF NOT EXISTS idx_pgdog_users_database ON pgdog_users(database);

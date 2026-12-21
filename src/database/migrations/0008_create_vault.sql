CREATE TABLE IF NOT EXISTS vault (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    salt TEXT NOT NULL,
    argon_memory_cost INTEGER NOT NULL,
    argon_iterations INTEGER NOT NULL,
    argon_parallelism INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    version INTEGER NOT NULL
);

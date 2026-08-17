import sqlite3


DATABASE_NAME = "pulseflow.db"


def get_connection():
    connection = sqlite3.connect(
        DATABASE_NAME,
        check_same_thread=False
    )

    connection.row_factory = sqlite3.Row

    return connection


def initialize_database():

    connection = get_connection()

    cursor = connection.cursor()

    # Rules created by the creator
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS rules (
            rule_id TEXT PRIMARY KEY,
            keyword TEXT NOT NULL,
            dm_message TEXT NOT NULL,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)

    # Webhook events we have received
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS events (
            event_id TEXT PRIMARY KEY,
            event_type TEXT NOT NULL,
            comment_id TEXT,
            user_id TEXT,
            received_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)

    # DM jobs waiting to be processed
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS dm_jobs (
            job_id TEXT PRIMARY KEY,
            rule_id TEXT NOT NULL,
            user_id TEXT NOT NULL,
            comment_id TEXT,
            message TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'queued',
            attempts INTEGER NOT NULL DEFAULT 0,
            dm_id TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,

            UNIQUE(rule_id, user_id)
        )
    """)

    # Statistics
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS stats (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            duplicates_blocked INTEGER NOT NULL DEFAULT 0
        )
    """)

    cursor.execute("""
        INSERT OR IGNORE INTO stats (id, duplicates_blocked)
        VALUES (1, 0)
    """)

    connection.commit()

    connection.close()
    
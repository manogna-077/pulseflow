import hmac
import hashlib
import json

from fastapi import FastAPI, BackgroundTasks, Request, HTTPException
from pydantic import BaseModel
from dotenv import load_dotenv

import os
import uuid
import sqlite3
import requests
import time
import threading

import database



# =============================
# ENVIRONMENT
# =============================

load_dotenv()

PSEUDOGRAM_API_KEY = os.getenv("PSEUDOGRAM_API_KEY")

PSEUDOGRAM_BASE_URL = "https://pseudogram-api.onrender.com"


# =============================
# APP
# =============================

app = FastAPI()

database.initialize_database()


# =============================
# DATA MODELS
# =============================

class Rule(BaseModel):
    keyword: str
    dm_message: str


class WebhookEvent(BaseModel):
    event_id: str
    event_type: str
    sent_at: str
    data: dict


# =============================
# RATE LIMIT CONTROL
# PseudoGram: 10 requests / 60 sec
# =============================

dm_lock = threading.Lock()
request_times = []


def wait_for_rate_limit():

    global request_times

    while True:

        with dm_lock:

            now = time.time()

            request_times[:] = [
                t for t in request_times
                if now - t < 60
            ]

            if len(request_times) < 10:

                request_times.append(now)
                return

            wait_time = 60 - (now - request_times[0])

        if wait_time > 0:
            time.sleep(wait_time)


# =============================
# HOME
# =============================

@app.get("/")
def home():

    return {
        "message": "PulseFlow is alive!"
    }


# =============================
# CREATE RULE
# =============================

@app.post("/rules", status_code=201)
def create_rule(rule: Rule):

    rule_id = str(uuid.uuid4())

    connection = database.get_connection()
    cursor = connection.cursor()

    cursor.execute(
        """
        INSERT INTO rules
        (
            rule_id,
            keyword,
            dm_message
        )
        VALUES (?, ?, ?)
        """,
        (
            rule_id,
            rule.keyword,
            rule.dm_message
        )
    )

    connection.commit()
    connection.close()

    return {
        "rule_id": rule_id,
        "keyword": rule.keyword,
        "dm_message": rule.dm_message
    }


# =============================
# PROCESS DM JOB
# =============================

def process_dm_job(job_id):

    max_attempts = 3

    for attempt_number in range(1, max_attempts + 1):

        connection = database.get_connection()
        cursor = connection.cursor()

        cursor.execute(
            """
            SELECT *
            FROM dm_jobs
            WHERE job_id = ?
            """,
            (job_id,)
        )

        job = cursor.fetchone()

        connection.close()

        if not job:
            print(f"DM job not found: {job_id}")
            return

        if job["status"] != "queued":
            return

        print(
            f"Processing DM job: {job_id} "
            f"(attempt {attempt_number})"
        )

        try:

            # Respect PseudoGram's 10 requests / 60 sec limit
            wait_for_rate_limit()

            response = requests.post(
                f"{PSEUDOGRAM_BASE_URL}/v1/dm/send",
                headers={
                    "X-API-Key": PSEUDOGRAM_API_KEY,
                    "Content-Type": "application/json",
                    "Idempotency-Key": job_id
                },
                json={
                    "recipient_user_id": job["user_id"],
                    "message": job["message"],
                    "comment_id": job["comment_id"]
                },
                timeout=10
            )

            print(
                f"PseudoGram response: {response.status_code}"
            )

            # =================================
            # SUCCESS
            # PseudoGram may return 200 or 202
            # =================================

            if response.status_code in (200, 202):

                try:
                    result = response.json()
                except Exception:
                    result = {}

                dm_id = result.get("dm_id")

                connection = database.get_connection()
                cursor = connection.cursor()

                cursor.execute(
                    """
                    UPDATE dm_jobs
                    SET status = 'sent',
                        dm_id = ?
                    WHERE job_id = ?
                    """,
                    (
                        dm_id,
                        job_id
                    )
                )

                connection.commit()
                connection.close()

                print(
                    f"DM accepted by PseudoGram: {dm_id}"
                )

                return


            # =================================
            # RATE LIMITED
            # =================================

            if response.status_code == 429:

                retry_after = int(
                    response.headers.get(
                        "Retry-After",
                        "10"
                    )
                )

                print(
                    f"Rate limited. "
                    f"Waiting {retry_after} seconds."
                )

                if attempt_number < max_attempts:

                    time.sleep(retry_after)

                    continue

                break


            # =================================
            # SERVER ERROR
            # =================================

            if response.status_code >= 500:

                print(
                    f"Server error from PseudoGram: "
                    f"{response.status_code}"
                )

                if attempt_number < max_attempts:

                    time.sleep(
                        2 ** attempt_number
                    )

                    continue

                break


            # =================================
            # INVALID REQUEST / OTHER ERROR
            # =================================

            print(
                f"DM failed with status "
                f"{response.status_code}"
            )

            break

        except requests.RequestException as error:

            print(
                f"Request error for job {job_id}: "
                f"{error}"
            )

            if attempt_number < max_attempts:

                time.sleep(
                    2 ** attempt_number
                )

                continue

            break

        except Exception as error:

            print(
                f"Unexpected DM worker error: "
                f"{error}"
            )

            if attempt_number < max_attempts:

                time.sleep(
                    2 ** attempt_number
                )

                continue

            break


    # =================================
    # PERMANENT FAILURE
    # =================================

    connection = database.get_connection()
    cursor = connection.cursor()

    cursor.execute(
        """
        UPDATE dm_jobs
        SET status = 'failed',
            attempts = attempts + 1
        WHERE job_id = ?
        """,
        (job_id,)
    )

    connection.commit()
    connection.close()

    print(
        f"DM job permanently failed: {job_id}"
    )


# =============================
# PROCESS WEBHOOK
# =============================

def process_comment(event: WebhookEvent):

    connection = database.get_connection()
    cursor = connection.cursor()

    try:

        data = event.data

        user = data.get("from", {})

        user_id = user.get("user_id")
        comment_id = data.get("comment_id")

        # =================================
        # 1. STORE EVENT
        # =================================

        try:

            cursor.execute(
                """
                INSERT INTO events
                (
                    event_id,
                    event_type,
                    comment_id,
                    user_id
                )
                VALUES (?, ?, ?, ?)
                """,
                (
                    event.event_id,
                    event.event_type,
                    comment_id,
                    user_id
                )
            )

            connection.commit()

        except sqlite3.IntegrityError:

            cursor.execute(
                """
                UPDATE stats
                SET duplicates_blocked =
                    duplicates_blocked + 1
                WHERE id = 1
                """
            )

            connection.commit()

            print(
                f"Duplicate event ignored: "
                f"{event.event_id}"
            )

            return

        # =================================
        # 2. ONLY PROCESS CREATED COMMENTS
        # =================================

        if event.event_type != "comment.created":

            return

        # =================================
        # 3. GET COMMENT TEXT
        # =================================

        text = data.get("text", "")

        # =================================
        # 4. GET RULES
        # =================================

        cursor.execute(
            """
            SELECT *
            FROM rules
            """
        )

        rules = cursor.fetchall()

        # =================================
        # 5. MATCH RULES
        # =================================

        for rule in rules:

            keyword = rule["keyword"]

            if keyword.lower() not in text.lower():
                continue

            # =================================
            # 6. CREATE DM JOB
            # =================================

            try:

                job_id = str(uuid.uuid4())

                cursor.execute(
                    """
                    INSERT INTO dm_jobs
                    (
                        job_id,
                        rule_id,
                        user_id,
                        comment_id,
                        message,
                        status
                    )
                    VALUES (?, ?, ?, ?, ?, 'queued')
                    """,
                    (
                        job_id,
                        rule["rule_id"],
                        user_id,
                        comment_id,
                        rule["dm_message"]
                    )
                )

                connection.commit()

                print(
                    f"DM job created: {job_id}"
                )

                # =================================
                # IMPORTANT:
                # Process DM OUTSIDE the webhook
                # =================================

                threading.Thread(
                    target=process_dm_job,
                    args=(job_id,),
                    daemon=True
                ).start()

            except sqlite3.IntegrityError:

                # UNIQUE(rule_id, user_id)
                # prevents duplicate DMs

                cursor.execute(
                    """
                    UPDATE stats
                    SET duplicates_blocked =
                        duplicates_blocked + 1
                    WHERE id = 1
                    """
                )

                connection.commit()

                print(
                    f"Duplicate DM blocked for user: "
                    f"{user_id}"
                )

    finally:

        connection.close()


# =============================
# WEBHOOK
# =============================

@app.post("/webhook")

@app.post("/webhook")
async def webhook(
    request: Request,
    background_tasks: BackgroundTasks
):
    raw_body = await request.body()

    signature = request.headers.get(
        "X-PseudoGram-Signature"
    )

    if not signature:
        raise HTTPException(
            status_code=401,
            detail="Missing webhook signature"
        )

    expected_signature = "sha256=" + hmac.new(
        PSEUDOGRAM_API_KEY.encode(),
        raw_body,
        hashlib.sha256
    ).hexdigest()

    if not hmac.compare_digest(
        signature,
        expected_signature
    ):
        raise HTTPException(
            status_code=401,
            detail="Invalid webhook signature"
        )

    try:
        event_data = json.loads(raw_body)
        event = WebhookEvent(**event_data)
    except Exception:
        raise HTTPException(
            status_code=400,
            detail="Invalid webhook payload"
        )

    background_tasks.add_task(
        process_comment,
        event
    )

    return {
        "status": "accepted",
        "event_id": event.event_id
    }


# =============================
# STATS
# =============================

@app.get("/stats")
def stats():

    connection = database.get_connection()
    cursor = connection.cursor()

    # Sent
    cursor.execute(
        """
        SELECT COUNT(*)
        FROM dm_jobs
        WHERE status = 'sent'
        """
    )

    sent = cursor.fetchone()[0]

    # Failed
    cursor.execute(
        """
        SELECT COUNT(*)
        FROM dm_jobs
        WHERE status = 'failed'
        """
    )

    failed = cursor.fetchone()[0]

    # Queued
    cursor.execute(
        """
        SELECT COUNT(*)
        FROM dm_jobs
        WHERE status = 'queued'
        """
    )

    queued = cursor.fetchone()[0]

    # Duplicates
    cursor.execute(
        """
        SELECT duplicates_blocked
        FROM stats
        WHERE id = 1
        """
    )

    row = cursor.fetchone()

    duplicates_blocked = (
        row[0]
        if row
        else 0
    )

    connection.close()

    return {
        "sent": sent,
        "failed": failed,
        "queued": queued,
        "duplicates_blocked": duplicates_blocked
    }
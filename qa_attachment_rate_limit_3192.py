import asyncio
import uuid
from pathlib import Path

import httpx

from main import UPLOAD_DIR
from database import get_connection, create_group_conversation

BASE = "http://127.0.0.1:8002"
SUFFIX = uuid.uuid4().hex[:10]
PASSWORD = "QA_RateLimit_2026!"

USER_A = "qa_rl_a_" + SUFFIX
USER_B = "qa_rl_b_" + SUFFIX

UID_A = None
UID_B = None
CID = None

results = []


def record(name, passed):
    results.append((name, bool(passed)))
    print(("PASS" if passed else "FAIL") + " | " + name)


async def register(client, username):
    response = await client.post(
        "/register",
        json={
            "username": username,
            "password": PASSWORD,
            "full_name": username,
        },
    )
    if response.status_code != 200:
        raise RuntimeError(
            f"Registration failed: {response.status_code} {response.text}"
        )
    return response.json()["user_id"]


async def login(client, username):
    response = await client.post(
        "/login",
        json={
            "username": username,
            "password": PASSWORD,
        },
    )
    if response.status_code != 200:
        raise RuntimeError(
            f"Login failed: {response.status_code} {response.text}"
        )


def cleanup_database():
    if CID is None and UID_A is None and UID_B is None:
        return

    conn = get_connection()
    try:
        with conn.cursor() as cur:
            user_ids = [
                uid for uid in (UID_A, UID_B)
                if uid is not None
            ]

            if CID is not None:
                cur.execute(
                    "SELECT id FROM messages WHERE conversation_id=%s",
                    (CID,),
                )
                message_ids = [row[0] for row in cur.fetchall()]

                if message_ids:
                    marks = ",".join(["%s"] * len(message_ids))
                    for table in (
                        "message_attachments",
                        "message_reactions",
                        "message_receipts",
                        "notifications",
                    ):
                        cur.execute(
                            f"DELETE FROM {table} "
                            f"WHERE message_id IN ({marks})",
                            message_ids,
                        )

                    cur.execute(
                        f"DELETE FROM messages WHERE id IN ({marks})",
                        message_ids,
                    )

                cur.execute(
                    "DELETE FROM notifications WHERE conversation_id=%s",
                    (CID,),
                )
                cur.execute(
                    "DELETE FROM conversation_members WHERE conversation_id=%s",
                    (CID,),
                )
                cur.execute(
                    "DELETE FROM conversations WHERE id=%s",
                    (CID,),
                )

            if user_ids:
                marks = ",".join(["%s"] * len(user_ids))
                cur.execute(
                    f"DELETE FROM notifications "
                    f"WHERE recipient_id IN ({marks}) OR sender_id IN ({marks})",
                    user_ids + user_ids,
                )
                cur.execute(
                    f"DELETE FROM conversation_members WHERE user_id IN ({marks})",
                    user_ids,
                )
                cur.execute(
                    f"DELETE FROM users WHERE id IN ({marks})",
                    user_ids,
                )

        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


async def main():
    global UID_A, UID_B, CID

    client_a = httpx.AsyncClient(
        base_url=BASE,
        timeout=30,
        trust_env=False,
    )
    client_b = httpx.AsyncClient(
        base_url=BASE,
        timeout=30,
        trust_env=False,
    )

    initial_files = {
        p.name for p in UPLOAD_DIR.iterdir() if p.is_file()
    } if UPLOAD_DIR.exists() else set()

    try:
        print("========== 1. CREATE TEST USERS ==========")
        UID_A = await register(client_a, USER_A)
        UID_B = await register(client_b, USER_B)
        record("Two isolated QA users registered", True)

        CID = await asyncio.to_thread(
            create_group_conversation,
            UID_A,
            "QA Upload Rate Limit " + SUFFIX,
            [UID_B],
        )
        record("Isolated QA conversation created", CID is not None)

        print("========== 2. LOGIN ==========")
        await login(client_a, USER_A)
        await login(client_b, USER_B)
        record("QA users authenticated", True)

        print("========== 3. FIVE INVALID SIGNATURE UPLOADS ==========")

        responses = []
        for number in range(1, 6):
            response = await client_a.post(
                f"/upload/{CID}",
                files={
                    "upload": (
                        f"invalid_{number}.png",
                        b"NOT_A_REAL_PNG",
                        "image/png",
                    )
                },
            )
            responses.append(response.status_code)
            print(
                f"Request {number}: HTTP {response.status_code}"
            )

        record(
            "First five requests reached file signature validation",
            responses == [400, 400, 400, 400, 400],
        )

        print("========== 4. SIXTH REQUEST ==========")

        sixth = await client_a.post(
            f"/upload/{CID}",
            files={
                "upload": (
                    "sixth.png",
                    b"NOT_A_REAL_PNG",
                    "image/png",
                )
            },
        )

        print("Request 6:", sixth.status_code, sixth.text[:300])

        record(
            "Sixth request rejected with HTTP 429",
            sixth.status_code == 429,
        )

        print("========== 5. FILESYSTEM CHECK ==========")

        current_files = {
            p.name for p in UPLOAD_DIR.iterdir() if p.is_file()
        } if UPLOAD_DIR.exists() else set()

        new_files = current_files - initial_files
        part_files = [
            name for name in new_files if name.endswith(".part")
        ]

        record(
            "No new upload files were left behind",
            len(new_files) == 0,
        )
        record(
            "No temporary .part files were left behind",
            len(part_files) == 0,
        )

    except Exception as exc:
        print("ERROR |", type(exc).__name__, str(exc))
        record("Test completed without unexpected exception", False)

    finally:
        await client_a.aclose()
        await client_b.aclose()

        try:
            await asyncio.to_thread(cleanup_database)
            print("QA database cleanup completed.")
        except Exception as exc:
            print("CLEANUP ERROR:", type(exc).__name__, str(exc))
            record("QA database cleanup", False)

    print("\n========== FINAL RESULTS ==========")
    passed = sum(1 for _, ok in results if ok)
    failed = len(results) - passed

    for name, ok in results:
        print(("PASS" if ok else "FAIL") + " | " + name)

    print(f"TOTAL: {passed}/{len(results)} PASS")
    print(f"FAILED: {failed}")

    if failed:
        print("RESULT | ATTACHMENT RATE LIMIT QA FAILED")
        raise SystemExit(1)

    print("RESULT | ALL TESTS PASSED")


if __name__ == "__main__":
    asyncio.run(main())

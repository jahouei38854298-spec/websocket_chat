import asyncio
import json
import uuid

import httpx
from websockets.asyncio.client import connect

from main import FRONTEND_ORIGIN
from database import get_connection

BASE = "http://127.0.0.1:8002"
WS_URL = "ws://127.0.0.1:8002/ws"

suffix = uuid.uuid4().hex[:10]
user_a = "qa3174_a_" + suffix
user_b = "qa3174_b_" + suffix
password = "QA_Test_2026_3174"

uid_a = uid_b = None
conversation_id = None
ws_a1 = ws_a2 = ws_b = None

results = []
messages = {}


def record(label, passed):
    results.append((label, bool(passed)))
    print(("PASS" if passed else "FAIL") + " | " + label)


async def register(client, username):
    response = await client.post(
        "/register",
        json={
            "username": username,
            "password": password,
            "full_name": username,
        }
    )

    if response.status_code != 200:
        raise RuntimeError(
            f"Registration failed: {username}: {response.text}"
        )

    return response.json()["user_id"]


async def login_connect(client, username):
    response = await client.post(
        "/login",
        json={
            "username": username,
            "password": password,
        }
    )

    if response.status_code != 200:
        raise RuntimeError(
            f"Login failed: {username}: {response.text}"
        )

    cookie = client.cookies.get("chat_session")

    return await connect(
        WS_URL,
        origin=FRONTEND_ORIGIN,
        additional_headers={
            "Cookie": f"chat_session={cookie}"
        },
        open_timeout=10,
    )


async def drain(ws, duration=0.4):
    end = asyncio.get_running_loop().time() + duration

    while asyncio.get_running_loop().time() < end:
        try:
            await asyncio.wait_for(
                ws.recv(),
                end - asyncio.get_running_loop().time()
            )
        except Exception:
            break


async def collect_events(ws, event_type, expected_contents, timeout=20):
    expected = set(expected_contents)
    collected = {}

    async def wait():
        while len(collected) < len(expected):
            raw = await ws.recv()

            try:
                event = json.loads(raw)
            except Exception:
                continue

            if not isinstance(event, dict):
                continue

            if event.get("type") != event_type:
                continue

            content = event.get("content")

            if content not in expected:
                continue

            collected[content] = event

        return collected

    try:
        return await asyncio.wait_for(wait(), timeout)
    except asyncio.TimeoutError:
        return collected


def cleanup():
    conn = get_connection()

    try:
        with conn.cursor() as cur:

            user_ids = [
                uid for uid in (uid_a, uid_b)
                if uid is not None
            ]

            conversation_ids = []

            # پیدا کردن تمام گفت‌وگوهای متعلق به کاربران QA
            if user_ids:
                ph = ",".join(["%s"] * len(user_ids))

                cur.execute(
                    f"""
                    SELECT DISTINCT conversation_id
                    FROM conversation_members
                    WHERE user_id IN ({ph})
                    """,
                    tuple(user_ids)
                )

                conversation_ids = [
                    row[0] for row in cur.fetchall()
                ]

            message_ids = []

            # پیدا کردن پیام‌های گفت‌وگوهای QA
            if conversation_ids:
                ph = ",".join(["%s"] * len(conversation_ids))

                cur.execute(
                    f"""
                    SELECT id
                    FROM messages
                    WHERE conversation_id IN ({ph})
                    """,
                    tuple(conversation_ids)
                )

                message_ids = [
                    row[0] for row in cur.fetchall()
                ]

            # پاک کردن وابستگی‌های پیام
            if message_ids:
                ph = ",".join(["%s"] * len(message_ids))

                for table in (
                    "message_attachments",
                    "message_reactions",
                    "message_receipts",
                ):
                    cur.execute(
                        f"DELETE FROM {table} WHERE message_id IN ({ph})",
                        tuple(message_ids)
                    )

                cur.execute(
                    f"DELETE FROM notifications WHERE message_id IN ({ph})",
                    tuple(message_ids)
                )

                cur.execute(
                    f"DELETE FROM messages WHERE id IN ({ph})",
                    tuple(message_ids)
                )

            # پاک کردن وابستگی‌های گفت‌وگو
            if conversation_ids:
                ph = ",".join(["%s"] * len(conversation_ids))

                cur.execute(
                    f"""
                    DELETE FROM notifications
                    WHERE conversation_id IN ({ph})
                    """,
                    tuple(conversation_ids)
                )

                cur.execute(
                    f"""
                    DELETE FROM conversation_members
                    WHERE conversation_id IN ({ph})
                    """,
                    tuple(conversation_ids)
                )

                cur.execute(
                    f"DELETE FROM conversations WHERE id IN ({ph})",
                    tuple(conversation_ids)
                )

            # پاک کردن کاربران موقت QA
            if user_ids:
                ph = ",".join(["%s"] * len(user_ids))

                cur.execute(
                    f"""
                    DELETE FROM notifications
                    WHERE recipient_id IN ({ph})
                       OR sender_id IN ({ph})
                    """,
                    tuple(user_ids + user_ids)
                )

                cur.execute(
                    f"DELETE FROM conversation_members WHERE user_id IN ({ph})",
                    tuple(user_ids)
                )

                cur.execute(
                    f"DELETE FROM users WHERE id IN ({ph})",
                    tuple(user_ids)
                )

        conn.commit()

        print("CLEANUP | PASS")
        print("QA users, conversations and messages removed.")

    except Exception:
        conn.rollback()
        print("CLEANUP | FAIL")
        raise

    finally:
        conn.close()


async def main():
    global uid_a, uid_b, conversation_id
    global ws_a1, ws_a2, ws_b

    client_a = httpx.AsyncClient(base_url=BASE, timeout=15)
    client_b = httpx.AsyncClient(base_url=BASE, timeout=15)

    try:
        print("\n========== 1. REGISTER ==========")

        uid_a = await register(client_a, user_a)
        uid_b = await register(client_b, user_b)

        record("Register A", uid_a is not None)
        record("Register B", uid_b is not None)

        print("\n========== 2. CONNECT SESSIONS ==========")

        ws_a1 = await login_connect(client_a, user_a)
        ws_a2 = await login_connect(client_a, user_a)
        ws_b = await login_connect(client_b, user_b)

        await drain(ws_a1)
        await drain(ws_a2)
        await drain(ws_b)

        record("A session 1 connected", ws_a1 is not None)
        record("A session 2 connected", ws_a2 is not None)
        record("B connected", ws_b is not None)

        print("\n========== 3. PREPARE MESSAGES ==========")

        contents_a1 = [
            f"QA3174_A1_{i}_{suffix}"
            for i in range(10)
        ]

        contents_a2 = [
            f"QA3174_A2_{i}_{suffix}"
            for i in range(10)
        ]

        all_contents = contents_a1 + contents_a2

        record("Prepared 20 unique messages", len(set(all_contents)) == 20)

        print("\n========== 4. CONCURRENT SEND ==========")

        async def send_batch(ws, contents):
            await asyncio.gather(*[
                ws.send(json.dumps({
                    "target": user_b,
                    "message": content,
                }))
                for content in contents
            ])

        await asyncio.gather(
            send_batch(ws_a1, contents_a1),
            send_batch(ws_a2, contents_a2),
        )

        print("20 messages sent concurrently.")

        print("\n========== 5. COLLECT EVENTS ==========")

        received_b, confirmations_a1, confirmations_a2 = (
            await asyncio.gather(
                collect_events(ws_b, "new_message", all_contents),
                collect_events(ws_a1, "message_sent", all_contents),
                collect_events(ws_a2, "message_sent", all_contents),
            )
        )

        record(
            "Recipient B received all 20 messages",
            len(received_b) == 20
        )

        record(
            "Session A1 received all 20 confirmations",
            len(confirmations_a1) == 20
        )

        record(
            "Session A2 received all 20 confirmations",
            len(confirmations_a2) == 20
        )

        record(
            "No missing messages at recipient",
            set(received_b) == set(all_contents)
        )

        record(
            "No missing confirmations at A1",
            set(confirmations_a1) == set(all_contents)
        )

        record(
            "No missing confirmations at A2",
            set(confirmations_a2) == set(all_contents)
        )

        print("\n========== 6. MESSAGE ID VALIDATION ==========")

        ids_b = [
            event.get("id")
            for event in received_b.values()
        ]

        record(
            "All recipient message IDs present",
            all(mid is not None for mid in ids_b)
        )

        record(
            "20 unique message IDs",
            len(set(ids_b)) == 20
        )

        print("\n========== 7. CONVERSATION VALIDATION ==========")

        conversation_ids = {
            event.get("conversation_id")
            for event in received_b.values()
        }

        record(
            "All messages belong to same conversation",
            len(conversation_ids) == 1
            and None not in conversation_ids
        )

        if len(conversation_ids) == 1:
            conversation_id = next(iter(conversation_ids))

        print("\n========== 8. SENDER ID VALIDATION ==========")

        sender_ids = {
            event.get("sender_id")
            for event in received_b.values()
        }

        record(
            "All messages have sender identity",
            len(sender_ids) == 1
            and None not in sender_ids
        )

        print("\n========== 9. FINAL SUMMARY ==========")

    finally:
        for ws in (ws_a1, ws_a2, ws_b):
            if ws is not None:
                try:
                    await ws.close()
                except Exception:
                    pass

        await client_a.aclose()
        await client_b.aclose()

        cleanup()

        passed = sum(status for _, status in results)
        failed = sum(not status for _, status in results)

        for label, status in results:
            print(("PASS" if status else "FAIL") + " | " + label)

        print(f"\nTOTAL: {len(results)}")
        print(f"PASS: {passed}")
        print(f"FAIL: {failed}")

        if failed == 0:
            print("RESULT: ALL TESTS PASSED")
        else:
            print("RESULT: TEST FAILURE")


if __name__ == "__main__":
    asyncio.run(main())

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
user_a = "qa3173_a_" + suffix
user_b = "qa3173_b_" + suffix
password = "QA_Test_2026_3173"

uid_a = uid_b = None
conversation_id = None

ws_a1 = ws_a2 = ws_b = None
results = []


def record(label, passed):
    results.append((label, bool(passed)))
    print(("PASS" if passed else "FAIL") + " | " + label)


async def receive_event(ws, event_type, expected_content=None, timeout=8):
    async def wait():
        while True:
            raw = await ws.recv()

            try:
                event = json.loads(raw)
            except Exception:
                continue

            if not isinstance(event, dict):
                continue

            if event.get("type") != event_type:
                continue

            if expected_content is not None:
                if event.get("content") != expected_content:
                    continue

            return event

    try:
        return await asyncio.wait_for(wait(), timeout)
    except asyncio.TimeoutError:
        return None


async def drain(ws, duration=0.3):
    end = asyncio.get_running_loop().time() + duration

    while asyncio.get_running_loop().time() < end:
        try:
            await asyncio.wait_for(
                ws.recv(),
                end - asyncio.get_running_loop().time()
            )
        except Exception:
            break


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


def cleanup():
    conn = get_connection()

    try:
        with conn.cursor() as cur:
            user_ids = [
                uid for uid in (uid_a, uid_b)
                if uid is not None
            ]

            conversation_ids = (
                [conversation_id]
                if conversation_id is not None
                else []
            )

            message_ids = []

            for cid in conversation_ids:
                cur.execute(
                    "SELECT id FROM messages WHERE conversation_id=%s",
                    (cid,)
                )
                message_ids.extend(
                    row[0] for row in cur.fetchall()
                )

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

            if conversation_ids:
                ph = ",".join(["%s"] * len(conversation_ids))

                cur.execute(
                    f"DELETE FROM notifications WHERE conversation_id IN ({ph})",
                    tuple(conversation_ids)
                )

                cur.execute(
                    f"DELETE FROM conversation_members WHERE conversation_id IN ({ph})",
                    tuple(conversation_ids)
                )

                cur.execute(
                    f"DELETE FROM conversations WHERE id IN ({ph})",
                    tuple(conversation_ids)
                )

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

        record("Register user A", uid_a is not None)
        record("Register user B", uid_b is not None)

        print("\n========== 2. MULTIPLE SESSIONS ==========")

        ws_a1 = await login_connect(client_a, user_a)
        ws_a2 = await login_connect(client_a, user_a)
        ws_b = await login_connect(client_b, user_b)

        await drain(ws_a1)
        await drain(ws_a2)
        await drain(ws_b)

        record("Account A session 1 connected", ws_a1 is not None)
        record("Account A session 2 connected", ws_a2 is not None)
        record("Account B connected", ws_b is not None)

        print("\n========== 3. SEND FROM SESSION 1 ==========")

        text_1 = "QA_MULTI_3173_1_" + suffix

        await ws_a1.send(json.dumps({
            "target": user_b,
            "message": text_1,
            "client_message_id": str(uuid.uuid4()),
        }))

        event_b1 = await receive_event(
            ws_b, "new_message", text_1
        )

        event_a1 = await receive_event(
            ws_a1, "message_sent", text_1
        )

        event_a2 = await receive_event(
            ws_a2, "message_sent", text_1
        )

        record(
            "Session 1 receives sender confirmation",
            event_a1 is not None
        )

        record(
            "Session 2 receives sender confirmation",
            event_a2 is not None
        )

        record(
            "Account B receives message",
            event_b1 is not None
        )

        if event_b1:
            conversation_id = event_b1.get("conversation_id")

        if conversation_id is None and event_a1:
            conversation_id = event_a1.get("conversation_id")

        record(
            "Conversation ID obtained",
            conversation_id is not None
        )

        await drain(ws_a1)
        await drain(ws_a2)
        await drain(ws_b)

        print("\n========== 4. DISCONNECT SESSION 1 ==========")

        await ws_a1.close()
        await asyncio.sleep(1)

        record(
            "Session 1 closed",
            ws_a1.close_code is not None
        )

        # بررسی اینکه نشست دوم هنوز زنده است
        try:
            await ws_a2.send(json.dumps({
                "target": user_b,
                "message": "QA_MULTI_3173_AFTER_CLOSE_" + suffix,
                "client_message_id": str(uuid.uuid4()),
            }))

            event_b2 = await receive_event(
                ws_b,
                "new_message",
                "QA_MULTI_3173_AFTER_CLOSE_" + suffix
            )

            event_a2_after = await receive_event(
                ws_a2,
                "message_sent",
                "QA_MULTI_3173_AFTER_CLOSE_" + suffix
            )

            record(
                "Session 2 remains operational after session 1 disconnect",
                event_a2_after is not None
            )

            record(
                "Recipient receives message after disconnect",
                event_b2 is not None
            )

        except Exception as exc:
            print("ERROR | Session 2 test:", repr(exc))
            record(
                "Session 2 remains operational after session 1 disconnect",
                False
            )
            record(
                "Recipient receives message after disconnect",
                False
            )

        print("\n========== 5. DISCONNECT LAST SESSION ==========")

        await ws_a2.close()
        await ws_b.close()

        record("Session 2 closed", ws_a2.close_code is not None)
        record("Account B session closed", ws_b.close_code is not None)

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

        print("\n========== QA SUMMARY ==========")

        passed = sum(p for _, p in results)
        failed = sum(not p for _, p in results)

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

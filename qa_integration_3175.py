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
user_a = "qa3175_a_" + suffix
user_b = "qa3175_b_" + suffix
password = "QA_Test_2026_3175"

uid_a = uid_b = None
results = []

ws_a = ws_b = None
client_a = client_b = None

initial_message = f"QA3175_INITIAL_{suffix}"
offline_message = f"QA3175_OFFLINE_{suffix}"
recovery_message = f"QA3175_RECOVERY_{suffix}"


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
            f"Registration failed for {username}: {response.text}"
        )

    return response.json()["user_id"]


async def login(client, username):
    response = await client.post(
        "/login",
        json={
            "username": username,
            "password": password,
        }
    )

    if response.status_code != 200:
        raise RuntimeError(
            f"Login failed for {username}: {response.text}"
        )


async def open_ws(client):
    cookie = client.cookies.get("chat_session")

    if not cookie:
        raise RuntimeError("chat_session cookie not found")

    return await connect(
        WS_URL,
        origin=FRONTEND_ORIGIN,
        additional_headers={
            "Cookie": f"chat_session={cookie}"
        },
        open_timeout=10,
    )


async def receive_event(ws, event_type, content=None, timeout=10):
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

            if content is not None:
                if event.get("content") != content:
                    continue

            return event

    try:
        return await asyncio.wait_for(wait(), timeout)

    except asyncio.TimeoutError:
        return None


async def drain(ws, duration=0.5):
    end = asyncio.get_running_loop().time() + duration

    while asyncio.get_running_loop().time() < end:
        try:
            await asyncio.wait_for(
                ws.recv(),
                end - asyncio.get_running_loop().time()
            )

        except Exception:
            break


def contains_content(value, target):
    if isinstance(value, dict):
        return any(
            contains_content(item, target)
            for item in value.values()
        )

    if isinstance(value, list):
        return any(
            contains_content(item, target)
            for item in value
        )

    return value == target


async def receive_history_with_content(ws, target, timeout=15):
    async def wait():
        while True:
            raw = await ws.recv()

            try:
                event = json.loads(raw)

            except Exception:
                continue

            if not isinstance(event, dict):
                continue

            if event.get("type") != "message_history":
                continue

            if contains_content(event, target):
                return event

    try:
        return await asyncio.wait_for(wait(), timeout)

    except asyncio.TimeoutError:
        return None


def cleanup():
    user_ids = [
        uid for uid in (uid_a, uid_b)
        if uid is not None
    ]

    if not user_ids:
        print("CLEANUP | SKIPPED | No QA users registered")
        return

    conn = get_connection()

    try:
        with conn.cursor() as cur:

            ph_users = ",".join(["%s"] * len(user_ids))

            cur.execute(
                f"""
                SELECT DISTINCT conversation_id
                FROM conversation_members
                WHERE user_id IN ({ph_users})
                """,
                tuple(user_ids)
            )

            conversation_ids = [
                row[0] for row in cur.fetchall()
            ]

            message_ids = []

            if conversation_ids:
                ph_conversations = ",".join(
                    ["%s"] * len(conversation_ids)
                )

                cur.execute(
                    f"""
                    SELECT id
                    FROM messages
                    WHERE conversation_id IN ({ph_conversations})
                    """,
                    tuple(conversation_ids)
                )

                message_ids = [
                    row[0] for row in cur.fetchall()
                ]

            if message_ids:
                ph_messages = ",".join(
                    ["%s"] * len(message_ids)
                )

                for table in (
                    "message_attachments",
                    "message_reactions",
                    "message_receipts",
                ):
                    cur.execute(
                        f"""
                        DELETE FROM {table}
                        WHERE message_id IN ({ph_messages})
                        """,
                        tuple(message_ids)
                    )

                cur.execute(
                    f"""
                    DELETE FROM notifications
                    WHERE message_id IN ({ph_messages})
                    """,
                    tuple(message_ids)
                )

                cur.execute(
                    f"""
                    DELETE FROM messages
                    WHERE id IN ({ph_messages})
                    """,
                    tuple(message_ids)
                )

            if conversation_ids:
                ph_conversations = ",".join(
                    ["%s"] * len(conversation_ids)
                )

                cur.execute(
                    f"""
                    DELETE FROM notifications
                    WHERE conversation_id IN ({ph_conversations})
                    """,
                    tuple(conversation_ids)
                )

                cur.execute(
                    f"""
                    DELETE FROM conversation_members
                    WHERE conversation_id IN ({ph_conversations})
                    """,
                    tuple(conversation_ids)
                )

                cur.execute(
                    f"""
                    DELETE FROM conversations
                    WHERE id IN ({ph_conversations})
                    """,
                    tuple(conversation_ids)
                )

            cur.execute(
                f"""
                DELETE FROM notifications
                WHERE recipient_id IN ({ph_users})
                   OR sender_id IN ({ph_users})
                """,
                tuple(user_ids + user_ids)
            )

            cur.execute(
                f"""
                DELETE FROM conversation_members
                WHERE user_id IN ({ph_users})
                """,
                tuple(user_ids)
            )

            cur.execute(
                f"""
                DELETE FROM users
                WHERE id IN ({ph_users})
                """,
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
    global uid_a, uid_b
    global ws_a, ws_b
    global client_a, client_b

    client_a = httpx.AsyncClient(
        base_url=BASE,
        timeout=15
    )

    client_b = httpx.AsyncClient(
        base_url=BASE,
        timeout=15
    )

    try:

        print("\n========== 1. REGISTER USERS ==========")

        uid_a = await register(client_a, user_a)
        uid_b = await register(client_b, user_b)

        record("User A registered", uid_a is not None)
        record("User B registered", uid_b is not None)

        print("\n========== 2. LOGIN ==========")

        await login(client_a, user_a)
        await login(client_b, user_b)

        record("User A login", True)
        record("User B login", True)

        print("\n========== 3. INITIAL CONNECTION ==========")

        ws_a = await open_ws(client_a)
        ws_b = await open_ws(client_b)

        await drain(ws_a)
        await drain(ws_b)

        record("A WebSocket connected", ws_a is not None)
        record("B WebSocket connected", ws_b is not None)

        print("\n========== 4. INITIAL MESSAGE ==========")

        await ws_a.send(
            json.dumps({
                "target": user_b,
                "message": initial_message,
            })
        )

        event_b_initial = await receive_event(
            ws_b,
            "new_message",
            initial_message
        )

        event_a_initial = await receive_event(
            ws_a,
            "message_sent",
            initial_message
        )

        record(
            "B received initial message",
            event_b_initial is not None
        )

        record(
            "A received initial confirmation",
            event_a_initial is not None
        )

        print("\n========== 5. DISCONNECT B ==========")

        await ws_b.close()

        ws_b = None

        record("B WebSocket closed", True)

        await asyncio.sleep(1)

        print("\n========== 6. SEND WHILE B OFFLINE ==========")

        await ws_a.send(
            json.dumps({
                "target": user_b,
                "message": offline_message,
            })
        )

        event_a_offline = await receive_event(
            ws_a,
            "message_sent",
            offline_message,
            timeout=10
        )

        record(
            "Offline message accepted by sender",
            event_a_offline is not None
        )

        print("\n========== 7. RECONNECT B ==========")

        ws_b = await open_ws(client_b)

        record("B reconnected using same session", ws_b is not None)

        print("\n========== 8. RECOVERY HISTORY ==========")

        history_event = await receive_history_with_content(
            ws_b,
            offline_message,
            timeout=15
        )

        record(
            "Offline message found in history after reconnect",
            history_event is not None
            and contains_content(history_event, offline_message)
        )

        record(
            "Initial message retained in B history",
            history_event is not None
            and contains_content(history_event, initial_message)
        )

        print("\n========== 9. RECOVERY MESSAGE ==========")

        await ws_b.send(
            json.dumps({
                "target": user_a,
                "message": recovery_message,
            })
        )

        event_b_recovery = await receive_event(
            ws_b,
            "message_sent",
            recovery_message
        )

        event_a_recovery = await receive_event(
            ws_a,
            "new_message",
            recovery_message
        )

        record(
            "B received confirmation after recovery",
            event_b_recovery is not None
        )

        record(
            "A received message after B recovery",
            event_a_recovery is not None
        )


    except Exception as exc:

        record(
            f"Unexpected test exception: {type(exc).__name__}: {exc}",
            False
        )

    finally:

        print("\n========== 11. CLOSE CONNECTIONS ==========")

        for ws in (ws_a, ws_b):
            if ws is not None:
                try:
                    await ws.close()
                except Exception:
                    pass

        if client_a is not None:
            await client_a.aclose()

        if client_b is not None:
            await client_b.aclose()

        print("\n========== 12. CLEANUP ==========")

        try:
            cleanup()

        except Exception as exc:
            record(
                f"Cleanup exception: {type(exc).__name__}: {exc}",
                False
            )

        print("\n========== 13. FINAL SUMMARY ==========")

        for label, status in results:
            print(
                ("PASS" if status else "FAIL")
                + " | "
                + label
            )

        passed = sum(
            status for _, status in results
        )

        failed = sum(
            not status for _, status in results
        )

        print(f"\nTOTAL: {len(results)}")
        print(f"PASS: {passed}")
        print(f"FAIL: {failed}")

        if failed == 0:
            print("RESULT: ALL TESTS PASSED")

        else:
            print("RESULT: TEST FAILURE")


if __name__ == "__main__":
    asyncio.run(main())

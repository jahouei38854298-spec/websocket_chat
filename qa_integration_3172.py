import asyncio
import json
import uuid

import httpx
from websockets.asyncio.client import connect

from main import FRONTEND_ORIGIN
from database import get_connection, get_private_conversation

BASE = "http://127.0.0.1:8002"
WS_URL = "ws://127.0.0.1:8002/ws"

suffix = uuid.uuid4().hex[:10]
password = "QA_Test_2026!"

user_a = "qa_priv_a_" + suffix
user_b = "qa_priv_b_" + suffix

uid_a = uid_b = None
conversation_id = None
message_1 = message_2 = None
ws_a = ws_b = None

results = []


def record(label, passed):
    results.append((label, bool(passed)))
    print(("PASS" if passed else "FAIL") + " | " + label)


async def receive_event(ws, event_type, expected_id=None, timeout=8):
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

            if expected_id is not None:
                actual_id = event.get("id", event.get("message_id"))

                if actual_id != expected_id:
                    continue

            return event

    try:
        return await asyncio.wait_for(wait(), timeout)
    except asyncio.TimeoutError:
        return None


async def drain(ws, duration=0.4):
    end = asyncio.get_running_loop().time() + duration

    while asyncio.get_running_loop().time() < end:
        try:
            await asyncio.wait_for(
                ws.recv(),
                end - asyncio.get_running_loop().time()
            )
        except asyncio.TimeoutError:
            break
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
            f"Registration failed for {username}: {response.text}"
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
            f"Login failed for {username}: {response.text}"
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


def db_messages():
    conn = get_connection()

    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, sender_id, content, reply_to_message_id,
                       deleted_at
                FROM messages
                WHERE conversation_id=%s
                ORDER BY id ASC
                """,
                (conversation_id,)
            )
            return cur.fetchall()
    finally:
        conn.close()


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
    global message_1, message_2, ws_a, ws_b

    client_a = httpx.AsyncClient(base_url=BASE, timeout=15)
    client_b = httpx.AsyncClient(base_url=BASE, timeout=15)

    try:
        print("\n========== 1. REGISTER ==========")

        uid_a = await register(client_a, user_a)
        uid_b = await register(client_b, user_b)

        record("Register user A", uid_a is not None)
        record("Register user B", uid_b is not None)

        print("\n========== 2. CONNECT ==========")

        ws_a = await login_connect(client_a, user_a)
        ws_b = await login_connect(client_b, user_b)

        await drain(ws_a)
        await drain(ws_b)

        record("WebSocket A connected", ws_a is not None)
        record("WebSocket B connected", ws_b is not None)

        print("\n========== 3. PRIVATE CONVERSATION ==========")

        # گفت‌وگو هنگام ارسال اولین پیام ایجاد خواهد شد.
        await drain(ws_a)
        await drain(ws_b)

        print("\n========== 4. SEND PRIVATE MESSAGE ==========")

        text_1 = "QA_PRIVATE_3172_" + suffix

        await ws_a.send(json.dumps({
            "target": user_b,
            "message": text_1,
        }))

        event_b_1 = await receive_event(
            ws_b,
            "new_message"
        )

        event_a_1 = await receive_event(
            ws_a,
            "message_sent"
        )

        record(
            "Recipient received private message",
            event_b_1 is not None
            and event_b_1.get("content") == text_1
            and event_b_1.get("conversation_id") is not None
        )

        record(
            "Sender received message_sent",
            event_a_1 is not None
            and event_a_1.get("content") == text_1
        )

        message_1 = (
            event_b_1.get("id")
            if event_b_1
            else (event_a_1.get("id") if event_a_1 else None)
        )

        conversation_id = (
            event_b_1.get("conversation_id")
            if event_b_1
            else (event_a_1.get("conversation_id") if event_a_1 else None)
        )

        record("First message ID obtained", message_1 is not None)
        record("Conversation ID obtained", conversation_id is not None)

        if message_1 is None or conversation_id is None:
            raise RuntimeError("Message or conversation ID not received")

        await drain(ws_a)
        await drain(ws_b)

        print("\n========== 5. REPLY ==========")

        text_2 = "QA_REPLY_3172_" + suffix

        await ws_b.send(json.dumps({
            "target": user_a,
            "message": text_2,
            "reply_to_message_id": message_1,
        }))

        event_a_2 = await receive_event(
            ws_a,
            "new_message"
        )

        event_b_2 = await receive_event(
            ws_b,
            "message_sent"
        )

        record(
            "Reply delivered to recipient",
            event_a_2 is not None
            and event_a_2.get("content") == text_2
        )

        record(
            "Reply sender confirmation",
            event_b_2 is not None
            and event_b_2.get("content") == text_2
        )

        message_2 = (
            event_a_2.get("id")
            if event_a_2
            else (event_b_2.get("id") if event_b_2 else None)
        )

        record("Reply message ID obtained", message_2 is not None)

        record(
            "Reply preview references first message",
            event_a_2 is not None
            and event_a_2.get("reply_to_message_id") == message_1
            and event_a_2.get("reply_to_content") == text_1
        )

        await drain(ws_a)
        await drain(ws_b)

        print("\n========== 6. OPEN HISTORY ==========")

        await ws_a.send(json.dumps({
            "type": "open_conversation",
            "conversation_id": conversation_id,
        }))

        history = await receive_event(
            ws_a,
            "message_history",
            timeout=8
        )

        record(
            "History event received",
            history is not None
        )

        history_messages = []

        if history:
            history_messages = history.get(
                "messages",
                history.get("message_history", [])
            )

            if isinstance(history_messages, dict):
                history_messages = history_messages.get(
                    "messages", []
                )

        if not isinstance(history_messages, list):
            history_messages = []

        history_ids = [
            msg.get("id")
            for msg in history_messages
            if isinstance(msg, dict)
        ]

        record(
            "History includes first message",
            message_1 in history_ids
        )

        record(
            "History includes reply",
            message_2 in history_ids
        )

        reply_history_entry = next(
            (
                msg for msg in history_messages
                if isinstance(msg, dict)
                and msg.get("id") == message_2
            ),
            None
        )

        record(
            "History preserves reply reference",
            reply_history_entry is not None
            and reply_history_entry.get("reply_to_message_id") == message_1
        )

        await drain(ws_a)

        print("\n========== 7. SEARCH ==========")

        await ws_a.send(json.dumps({
            "type": "message_search",
            "conversation_id": conversation_id,
            "keyword": suffix,
        }))

        search = await receive_event(
            ws_a,
            "search_results",
            timeout=8
        )

        record(
            "Search results event received",
            search is not None
        )

        search_results = (
            search.get("results", [])
            if search
            else []
        )

        search_ids = [
            msg.get("id")
            for msg in search_results
            if isinstance(msg, dict)
        ]

        record(
            "Search includes first message",
            message_1 in search_ids
        )

        record(
            "Search includes reply",
            message_2 in search_ids
        )

        print("\n========== 8. DATABASE ==========")

        rows = await asyncio.to_thread(db_messages)

        row_1 = next(
            (r for r in rows if r[0] == message_1),
            None
        )

        row_2 = next(
            (r for r in rows if r[0] == message_2),
            None
        )

        record(
            "First message persisted",
            row_1 is not None
            and row_1[2] == text_1
        )

        record(
            "Reply persisted",
            row_2 is not None
            and row_2[2] == text_2
        )

        record(
            "Reply relationship persisted",
            row_2 is not None
            and row_2[3] == message_1
        )

    except Exception as exc:
        print("\nTEST ERROR:", repr(exc))
        record("Test execution", False)

    finally:
        for ws in (ws_a, ws_b):
            if ws is not None:
                try:
                    await ws.close()
                except Exception:
                    pass

        await client_a.aclose()
        await client_b.aclose()

        if uid_a is not None or uid_b is not None:
            try:
                await asyncio.to_thread(cleanup)
            except Exception as exc:
                record("Cleanup", False)
                print("Cleanup error:", repr(exc))

    print("\n========== RESULTS 31.7.2 ==========")

    passed = sum(1 for _, p in results if p)
    failed = sum(1 for _, p in results if not p)

    for label, status in results:
        print(("PASS" if status else "FAIL") + " | " + label)

    print(f"\nTOTAL: {passed} PASS | {failed} FAIL")

    if failed:
        raise SystemExit(1)


asyncio.run(main())

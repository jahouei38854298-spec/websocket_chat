import asyncio
import json
import uuid

import httpx
from websockets.asyncio.client import connect

from main import FRONTEND_ORIGIN
from database import (
    get_connection,
    get_or_create_private_conversation,
    get_user_id,
    save_message,
    get_message_receipts,
)

BASE = "http://127.0.0.1:8002"
WS_URL = "ws://127.0.0.1:8002/ws"
PASSWORD = "QA_Test_2026_3178"

suffix = uuid.uuid4().hex[:10]
users = {
    name: f"qa3178_{name}_{suffix}"
    for name in ("a", "b", "c")
}

user_ids = {}
clients = {}
sockets = {}
results = []
message_ids = []


def record(label, passed):
    results.append((label, bool(passed)))
    print(("PASS" if passed else "FAIL") + " | " + label)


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
            f"Registration failed {username}: {response.text}"
        )

    return response.json()["user_id"]


async def login_connect(client, username):
    response = await client.post(
        "/login",
        json={
            "username": username,
            "password": PASSWORD,
        },
    )

    if response.status_code != 200:
        raise RuntimeError(
            f"Login failed {username}: {response.text}"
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


async def send_receipt(ws, event_type, message_id):
    await ws.send(
        json.dumps(
            {
                "type": event_type,
                "message_id": message_id,
            }
        )
    )


async def drain(ws, duration=0.5):
    end = asyncio.get_running_loop().time() + duration

    while asyncio.get_running_loop().time() < end:
        try:
            await asyncio.wait_for(
                ws.recv(),
                max(0.01, end - asyncio.get_running_loop().time()),
            )
        except Exception:
            break


async def wait_event(ws, event_type, message_id, timeout=10):
    async def wait():
        while True:
            raw = await ws.recv()

            try:
                event = json.loads(raw)
            except Exception:
                continue

            if not isinstance(event, dict):
                continue

            if (
                event.get("type") == event_type
                and event.get("message_id") == message_id
            ):
                return event

    try:
        return await asyncio.wait_for(wait(), timeout)
    except asyncio.TimeoutError:
        return None


def receipt_row(message_id, user_id):
    conn = get_connection()

    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT delivered_at, read_at
                FROM message_receipts
                WHERE message_id = %s AND user_id = %s
                """,
                (message_id, user_id),
            )
            return cur.fetchone()
    finally:
        conn.close()


def cleanup():
    ids = list(user_ids.values())

    if not ids:
        print("CLEANUP | SKIPPED | No QA users")
        return

    conn = get_connection()

    try:
        with conn.cursor() as cur:
            placeholders = ",".join(["%s"] * len(ids))

            cur.execute(
                f"""
                SELECT DISTINCT conversation_id
                FROM conversation_members
                WHERE user_id IN ({placeholders})
                """,
                tuple(ids),
            )

            conv_ids = [row[0] for row in cur.fetchall()]
            msg_ids = []

            if conv_ids:
                ph_conv = ",".join(["%s"] * len(conv_ids))

                cur.execute(
                    f"""
                    SELECT id
                    FROM messages
                    WHERE conversation_id IN ({ph_conv})
                    """,
                    tuple(conv_ids),
                )
                msg_ids = [row[0] for row in cur.fetchall()]

            if msg_ids:
                ph_msg = ",".join(["%s"] * len(msg_ids))

                for table in (
                    "message_attachments",
                    "message_reactions",
                    "message_receipts",
                ):
                    cur.execute(
                        f"DELETE FROM {table} WHERE message_id IN ({ph_msg})",
                        tuple(msg_ids),
                    )

                cur.execute(
                    f"DELETE FROM notifications WHERE message_id IN ({ph_msg})",
                    tuple(msg_ids),
                )

                cur.execute(
                    f"DELETE FROM messages WHERE id IN ({ph_msg})",
                    tuple(msg_ids),
                )

            if conv_ids:
                ph_conv = ",".join(["%s"] * len(conv_ids))

                cur.execute(
                    f"""
                    DELETE FROM notifications
                    WHERE conversation_id IN ({ph_conv})
                    """,
                    tuple(conv_ids),
                )

                cur.execute(
                    f"""
                    DELETE FROM conversation_members
                    WHERE conversation_id IN ({ph_conv})
                    """,
                    tuple(conv_ids),
                )

                cur.execute(
                    f"DELETE FROM conversations WHERE id IN ({ph_conv})",
                    tuple(conv_ids),
                )

            cur.execute(
                f"""
                DELETE FROM notifications
                WHERE recipient_id IN ({placeholders})
                   OR sender_id IN ({placeholders})
                """,
                tuple(ids + ids),
            )

            cur.execute(
                f"""
                DELETE FROM conversation_members
                WHERE user_id IN ({placeholders})
                """,
                tuple(ids),
            )

            cur.execute(
                f"DELETE FROM users WHERE id IN ({placeholders})",
                tuple(ids),
            )

        conn.commit()
        print("CLEANUP | PASS | QA users and associated records removed")

    except Exception:
        conn.rollback()
        print("CLEANUP | FAIL")
        raise

    finally:
        conn.close()


async def main():
    try:
        print("\n========== 1. REGISTER USERS ==========")

        for name in users:
            clients[name] = httpx.AsyncClient(
                base_url=BASE,
                timeout=15,
            )

        for name, username in users.items():
            user_ids[name] = await register(
                clients[name],
                username,
            )
            record(f"Register user {name.upper()}", True)

        print("\n========== 2. CONNECT USERS ==========")

        for name, username in users.items():
            sockets[name] = await login_connect(
                clients[name],
                username,
            )
            record(f"WebSocket {name.upper()} connected", True)

        for ws in sockets.values():
            await drain(ws, 0.5)

        print("\n========== 3. CREATE MESSAGE ==========")

        conversation_id = await asyncio.to_thread(
            get_or_create_private_conversation,
            user_ids["a"],
            user_ids["b"],
        )

        message_id = await asyncio.to_thread(
            save_message,
            user_ids["a"],
            conversation_id,
            f"QA3178 receipt test {suffix}",
            None,
        )

        message_ids.append(message_id)

        record("Create private conversation A-B", True)
        record("Create test message", message_id is not None)

        await drain(sockets["a"], 0.3)
        await drain(sockets["b"], 0.3)

        print("\n========== 4. DELIVERY RECEIPT ==========")

        await send_receipt(
            sockets["b"],
            "message_delivered",
            message_id,
        )

        delivery_event = await wait_event(
            sockets["a"],
            "message_delivered",
            message_id,
        )

        record(
            "Sender receives delivery event from B",
            isinstance(delivery_event, dict)
            and delivery_event.get("delivered_by") == users["b"],
        )

        row = receipt_row(message_id, user_ids["b"])

        record(
            "Delivery timestamp persisted",
            row is not None and row[0] is not None and row[1] is None,
        )

        first_delivered_at = row[0] if row else None

        print("\n========== 5. DUPLICATE DELIVERY ==========")

        await send_receipt(
            sockets["b"],
            "message_delivered",
            message_id,
        )

        await drain(sockets["a"], 0.5)

        row2 = receipt_row(message_id, user_ids["b"])

        record(
            "Duplicate delivery does not change timestamp",
            row2 is not None and row2[0] == first_delivered_at,
        )

        print("\n========== 6. READ RECEIPT ==========")

        await send_receipt(
            sockets["b"],
            "message_read",
            message_id,
        )

        read_event = await wait_event(
            sockets["a"],
            "message_read",
            message_id,
        )

        record(
            "Sender receives read event from B",
            isinstance(read_event, dict)
            and read_event.get("read_by") == users["b"],
        )

        row3 = receipt_row(message_id, user_ids["b"])

        record(
            "Read and delivery timestamps persisted",
            row3 is not None
            and row3[0] is not None
            and row3[1] is not None,
        )

        first_read_at = row3[1] if row3 else None

        print("\n========== 7. DUPLICATE READ ==========")

        await send_receipt(
            sockets["b"],
            "message_read",
            message_id,
        )

        await drain(sockets["a"], 0.5)

        row4 = receipt_row(message_id, user_ids["b"])

        record(
            "Duplicate read preserves timestamps",
            row4 is not None
            and row4[0] == row3[0]
            and row4[1] == first_read_at,
        )

        print("\n========== 8. SENDER SELF-RECEIPT ==========")

        await send_receipt(
            sockets["a"],
            "message_delivered",
            message_id,
        )

        self_row = receipt_row(message_id, user_ids["a"])

        record(
            "Sender cannot create own delivery receipt",
            self_row is None,
        )

        await send_receipt(
            sockets["a"],
            "message_read",
            message_id,
        )

        self_read_row = receipt_row(message_id, user_ids["a"])

        record(
            "Sender cannot create own read receipt",
            self_read_row is None,
        )

        print("\n========== 9. OUTSIDER RECEIPTS ==========")

        await send_receipt(
            sockets["c"],
            "message_delivered",
            message_id,
        )

        outsider_delivery = receipt_row(
            message_id,
            user_ids["c"],
        )

        record(
            "Outsider cannot create delivery receipt",
            outsider_delivery is None,
        )

        await send_receipt(
            sockets["c"],
            "message_read",
            message_id,
        )

        outsider_read = receipt_row(
            message_id,
            user_ids["c"],
        )

        record(
            "Outsider cannot create read receipt",
            outsider_read is None,
        )

        print("\\n========== 10. SOFT-DELETED MESSAGE RECEIPTS ==========")

        deleted_message_id = await asyncio.to_thread(
            save_message,
            user_ids["a"],
            conversation_id,
            f"QA3178 soft delete test {suffix}",
            None,
        )

        message_ids.append(deleted_message_id)

        record(
            "Create message for soft-delete test",
            deleted_message_id is not None,
        )

        await drain(sockets["a"], 0.3)
        await drain(sockets["b"], 0.3)

        # حذف پیام از مسیر WebSocket واقعی

        await sockets["a"].send(
            json.dumps({
                "type": "message_delete",
                "message_id": deleted_message_id,
            })
        )

        deleted_event = await wait_event(
            sockets["b"],
            "message_deleted",
            deleted_message_id,
        )

        record(
            "Soft-delete event received by B",
            isinstance(deleted_event, dict),
        )

        print("\\n========== 11. RECEIPTS AFTER SOFT DELETE ==========")

        # تلاش برای ثبت رسید تحویل

        await send_receipt(
            sockets["b"],
            "message_delivered",
            deleted_message_id,
        )

        await drain(sockets["a"], 0.5)

        deleted_delivery_row = receipt_row(
            deleted_message_id,
            user_ids["b"],
        )

        record(
            "Soft-deleted message blocks delivery receipt",
            deleted_delivery_row is None,
        )

        # تلاش برای ثبت رسید خواندن

        await send_receipt(
            sockets["b"],
            "message_read",
            deleted_message_id,
        )

        await drain(sockets["a"], 0.5)
        await drain(sockets["b"], 0.5)

        deleted_read_row = receipt_row(
            deleted_message_id,
            user_ids["b"],
        )

        record(
            "Soft-deleted message blocks read receipt",
            deleted_read_row is None,
        )

        print("\n========== 10. RECEIPT QUERY FUNCTION ==========")

        receipts = await asyncio.to_thread(
            get_message_receipts,
            [message_id],
            user_ids["b"],
        )

        record(
            "get_message_receipts returns persisted receipt",
            message_id in receipts
            and receipts[message_id]["delivered_at"] is not None
            and receipts[message_id]["read_at"] is not None,
        )

    except Exception as exc:
        record(
            f"Unexpected exception: {type(exc).__name__}: {exc}",
            False,
        )
        print(f"ERROR: {type(exc).__name__}: {exc}")

    finally:
        print("\n========== 11. CLOSE CONNECTIONS ==========")

        for ws in sockets.values():
            try:
                await ws.close()
            except Exception:
                pass

        for client in clients.values():
            try:
                await client.aclose()
            except Exception:
                pass

        print("\n========== 12. CLEANUP ==========")

        try:
            cleanup()
        except Exception as exc:
            record(
                f"Cleanup failed: {type(exc).__name__}: {exc}",
                False,
            )

        print("\n========== 13. FINAL RESULTS ==========")

        for label, passed in results:
            print(("PASS" if passed else "FAIL") + " | " + label)

        passed_count = sum(passed for _, passed in results)
        failed_count = sum(not passed for _, passed in results)

        print(f"\nTOTAL: {len(results)}")
        print(f"PASS: {passed_count}")
        print(f"FAIL: {failed_count}")

        if failed_count == 0:
            print("RESULT: ALL TESTS PASSED")
        else:
            print("RESULT: TEST FAILURE")


if __name__ == "__main__":
    asyncio.run(main())

import asyncio
import json
import uuid

import httpx
from websockets.asyncio.client import connect

from main import FRONTEND_ORIGIN
from database import get_connection

BASE = "http://127.0.0.1:8002"
WS_URL = "ws://127.0.0.1:8002/ws"
PASSWORD = "QA_Test_2026_3176"

suffix = uuid.uuid4().hex[:10]

users = {
    name: f"qa3176_{name}_{suffix}"
    for name in ("a", "b", "c", "d", "e")
}

user_ids = {}
clients = {}
sockets = {}

results = []
all_messages = {}
conversation_ids = set()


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
            "password": PASSWORD,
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


async def drain(ws, duration=0.5):
    end = asyncio.get_running_loop().time() + duration

    while asyncio.get_running_loop().time() < end:
        try:
            await asyncio.wait_for(
                ws.recv(),
                max(
                    0.01,
                    end - asyncio.get_running_loop().time()
                )
            )
        except Exception:
            break


async def collect_expected(ws, expected, timeout=30):
    """
    expected:
        {message_content: expected_event_type}
    """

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

            content = event.get("content")
            event_type = event.get("type")

            if content not in expected:
                continue

            if event_type != expected[content]:
                continue

            collected[content] = event

        return collected

    try:
        return await asyncio.wait_for(wait(), timeout)

    except asyncio.TimeoutError:
        return collected



async def monitor_isolation_user(ws, duration=4):
    """
    Monitor user E for QA3176 messages during concurrent sending.
    """

    unexpected = []
    deadline = asyncio.get_running_loop().time() + duration

    while True:
        remaining = deadline - asyncio.get_running_loop().time()

        if remaining <= 0:
            break

        try:
            raw = await asyncio.wait_for(
                ws.recv(),
                timeout=remaining
            )

        except asyncio.TimeoutError:
            break

        except Exception as exc:
            return {
                "unexpected": unexpected,
                "error": f"{type(exc).__name__}: {exc}"
            }

        try:
            event = json.loads(raw)
        except Exception:
            continue

        if not isinstance(event, dict):
            continue

        content = event.get("content")

        if (
            isinstance(content, str)
            and content.startswith("QA3176_")
        ):
            unexpected.append(event)

    return {
        "unexpected": unexpected,
        "error": None
    }


def cleanup():
    ids = list(user_ids.values())

    if not ids:
        print("CLEANUP | SKIPPED | No QA users")
        return

    conn = get_connection()

    try:
        with conn.cursor() as cur:

            ph_users = ",".join(["%s"] * len(ids))

            cur.execute(
                f"""
                SELECT DISTINCT conversation_id
                FROM conversation_members
                WHERE user_id IN ({ph_users})
                """,
                tuple(ids)
            )

            conv_ids = [
                row[0] for row in cur.fetchall()
            ]

            msg_ids = []

            if conv_ids:
                ph_conv = ",".join(["%s"] * len(conv_ids))

                cur.execute(
                    f"""
                    SELECT id
                    FROM messages
                    WHERE conversation_id IN ({ph_conv})
                    """,
                    tuple(conv_ids)
                )

                msg_ids = [
                    row[0] for row in cur.fetchall()
                ]

            if msg_ids:
                ph_msg = ",".join(["%s"] * len(msg_ids))

                for table in (
                    "message_attachments",
                    "message_reactions",
                    "message_receipts",
                ):
                    cur.execute(
                        f"""
                        DELETE FROM {table}
                        WHERE message_id IN ({ph_msg})
                        """,
                        tuple(msg_ids)
                    )

                cur.execute(
                    f"""
                    DELETE FROM notifications
                    WHERE message_id IN ({ph_msg})
                    """,
                    tuple(msg_ids)
                )

                cur.execute(
                    f"""
                    DELETE FROM messages
                    WHERE id IN ({ph_msg})
                    """,
                    tuple(msg_ids)
                )

            if conv_ids:
                ph_conv = ",".join(["%s"] * len(conv_ids))

                cur.execute(
                    f"""
                    DELETE FROM notifications
                    WHERE conversation_id IN ({ph_conv})
                    """,
                    tuple(conv_ids)
                )

                cur.execute(
                    f"""
                    DELETE FROM conversation_members
                    WHERE conversation_id IN ({ph_conv})
                    """,
                    tuple(conv_ids)
                )

                cur.execute(
                    f"""
                    DELETE FROM conversations
                    WHERE id IN ({ph_conv})
                    """,
                    tuple(conv_ids)
                )

            cur.execute(
                f"""
                DELETE FROM notifications
                WHERE recipient_id IN ({ph_users})
                   OR sender_id IN ({ph_users})
                """,
                tuple(ids + ids)
            )

            cur.execute(
                f"""
                DELETE FROM conversation_members
                WHERE user_id IN ({ph_users})
                """,
                tuple(ids)
            )

            cur.execute(
                f"""
                DELETE FROM users
                WHERE id IN ({ph_users})
                """,
                tuple(ids)
            )

        conn.commit()

        print("CLEANUP | PASS")
        print("QA users and associated DB records removed.")

    except Exception:
        conn.rollback()
        print("CLEANUP | FAIL")
        raise

    finally:
        conn.close()


async def main():
    pairs = [
        ("a", "b"),
        ("b", "c"),
        ("c", "d"),
        ("d", "a"),
    ]

    expected_by_user = {
        name: {}
        for name in users
    }

    try:
        print("\n========== 1. REGISTER FIVE USERS ==========")

        for name, username in users.items():
            clients[name] = httpx.AsyncClient(
                base_url=BASE,
                timeout=15
            )

        registration_results = await asyncio.gather(
            *[
                register(clients[name], username)
                for name, username in users.items()
            ],
            return_exceptions=True
        )

        registration_ok = True

        for name, result in zip(users, registration_results):

            if isinstance(result, Exception):
                print(f"FAIL | Register {name} | {result}")
                registration_ok = False
            else:
                user_ids[name] = result
                record(f"Register user {name.upper()}", True)

        record(
            "All five users registered",
            registration_ok and len(user_ids) == 5
        )

        if len(user_ids) != 5:
            raise RuntimeError("Registration incomplete.")

        print("\n========== 2. CONNECT USERS ==========")

        connection_results = await asyncio.gather(
            *[
                login_connect(clients[name], users[name])
                for name in users
            ],
            return_exceptions=True
        )

        for name, result in zip(users, connection_results):

            if isinstance(result, Exception):
                record(
                    f"WebSocket {name.upper()} connected",
                    False
                )
                raise result

            sockets[name] = result

            record(
                f"WebSocket {name.upper()} connected",
                True
            )

        await asyncio.gather(
            *[
                drain(ws, 0.7)
                for ws in sockets.values()
            ]
        )

        print("\n========== 3. PREPARE 40 MESSAGES ==========")

        suffixes = {}

        for sender, recipient in pairs:

            contents = [
                f"QA3176_{sender}_{recipient}_{i}_{suffix}"
                for i in range(10)
            ]

            suffixes[(sender, recipient)] = contents

            for content in contents:

                all_messages[content] = (
                    sender,
                    recipient
                )

                expected_by_user[sender][content] = (
                    "message_sent"
                )

                expected_by_user[recipient][content] = (
                    "new_message"
                )

        unique_contents = list(all_messages)

        record(
            "Prepared 40 unique messages",
            len(unique_contents) == 40
            and len(set(unique_contents)) == 40
        )

        print("\n========== 4. START EVENT COLLECTORS ==========")

        collectors = {
            name: asyncio.create_task(
                collect_expected(
                    sockets[name],
                    expected_by_user[name],
                    timeout=40
                )
            )
            for name in ("a", "b", "c", "d")
        }

        isolation_monitor = asyncio.create_task(
            monitor_isolation_user(
                sockets["e"],
                duration=5
            )
        )

        print("\n========== 5. SEND CONCURRENT MESSAGES ==========")

        async def send_batch(sender, recipient, contents):
            ws = sockets[sender]

            await asyncio.gather(
                *[
                    ws.send(json.dumps({
                        "target": users[recipient],
                        "message": content,
                    }))
                    for content in contents
                ]
            )

        await asyncio.gather(
            *[
                send_batch(
                    sender,
                    recipient,
                    suffixes[(sender, recipient)]
                )
                for sender, recipient in pairs
            ]
        )

        print("40 messages dispatched concurrently.")

        print("\n========== 6. COLLECT RESULTS ==========")

        collected = await asyncio.gather(
            *collectors.values()
        )

        collected_by_user = dict(
            zip(collectors.keys(), collected)
        )

        for name in ("a", "b", "c", "d"):

            expected = expected_by_user[name]
            actual = collected_by_user[name]

            record(
                f"{name.upper()} received all expected events",
                len(actual) == len(expected)
                and set(actual) == set(expected)
            )

        print("\n========== 7. VALIDATE MESSAGE DELIVERY ==========")

        recipient_received = {}

        for sender, recipient in pairs:

            contents = suffixes[(sender, recipient)]

            received = [
                content
                for content in contents
                if content in collected_by_user[recipient]
                and collected_by_user[recipient][content].get(
                    "type"
                ) == "new_message"
            ]

            recipient_received[(sender, recipient)] = received

            record(
                f"{sender.upper()} -> {recipient.upper()} received 10",
                len(received) == 10
            )

        print("\n========== 8. VALIDATE CONFIRMATIONS ==========")

        for sender, recipient in pairs:

            contents = suffixes[(sender, recipient)]

            confirmations = [
                content
                for content in contents
                if content in collected_by_user[sender]
                and collected_by_user[sender][content].get(
                    "type"
                ) == "message_sent"
            ]

            record(
                f"{sender.upper()} confirmed 10 outgoing messages",
                len(confirmations) == 10
            )

        print("\n========== 9. MESSAGE ID VALIDATION ==========")

        message_events = []

        for sender, recipient in pairs:

            for content in suffixes[(sender, recipient)]:

                event = collected_by_user[recipient].get(content)

                if (
                    event is not None
                    and event.get("type") == "new_message"
                ):
                    message_events.append(event)

        message_ids = [
            event.get("id")
            for event in message_events
        ]

        record(
            "All 40 received messages have IDs",
            len(message_ids) == 40
            and all(mid is not None for mid in message_ids)
        )

        record(
            "All 40 message IDs are unique",
            len(set(message_ids)) == 40
        )

        print("\n========== 10. CONVERSATION VALIDATION ==========")

        conversation_ids = {
            event.get("conversation_id")
            for event in message_events
        }

        record(
            "Four distinct conversations detected",
            len(conversation_ids) == 4
            and None not in conversation_ids
        )

        for sender, recipient in pairs:

            events = [
                collected_by_user[recipient][content]
                for content in suffixes[(sender, recipient)]
                if content in collected_by_user[recipient]
                and collected_by_user[recipient][content].get(
                    "type"
                ) == "new_message"
            ]

            pair_conv_ids = {
                event.get("conversation_id")
                for event in events
            }

            record(
                f"{sender.upper()}->{recipient.upper()} conversation consistent",
                len(pair_conv_ids) == 1
                and None not in pair_conv_ids
            )

        print("\n========== 11. SENDER ID VALIDATION ==========")

        for sender, recipient in pairs:

            events = [
                collected_by_user[recipient][content]
                for content in suffixes[(sender, recipient)]
                if content in collected_by_user[recipient]
                and collected_by_user[recipient][content].get(
                    "type"
                ) == "new_message"
            ]

            sender_ids = {
                event.get("sender_id")
                for event in events
            }

            record(
                f"{sender.upper()} sender identity consistent",
                len(sender_ids) == 1
                and next(iter(sender_ids), None) == user_ids[sender]
            )

        print("\n========== 12. ISOLATION USER E ==========")

        isolation_result = await isolation_monitor

        unexpected_events = isolation_result["unexpected"]

        record(
            "User E received no QA3176 test messages",
            len(unexpected_events) == 0
            and isolation_result["error"] is None
        )

        if isolation_result["error"]:
            print(
                "ISOLATION MONITOR ERROR | "
                + isolation_result["error"]
            )

        if unexpected_events:
            print(
                "UNEXPECTED EVENTS RECEIVED BY E:",
                len(unexpected_events)
            )

        # Verify E is not a member of any of the four test conversations.
        conn = get_connection()

        try:
            with conn.cursor() as cur:

                conv_ids_for_check = [
                    cid for cid in conversation_ids
                    if cid is not None
                ]

                if conv_ids_for_check:

                    placeholders = ",".join(
                        ["%s"] * len(conv_ids_for_check)
                    )

                    cur.execute(
                        f"""
                        SELECT COUNT(*)
                        FROM conversation_members
                        WHERE user_id = %s
                          AND conversation_id IN ({placeholders})
                        """,
                        tuple(
                            [user_ids["e"]]
                            + conv_ids_for_check
                        )
                    )

                    membership_count = cur.fetchone()[0]

                else:
                    membership_count = 0

            record(
                "User E is not a member of test conversations",
                membership_count == 0
            )

        finally:
            conn.close()

        print("\n========== 13. FINAL SUMMARY ==========")

    except Exception as exc:

        record(
            f"Unexpected exception: {type(exc).__name__}: {exc}",
            False
        )

    finally:

        print("\n========== 14. CLOSE CONNECTIONS ==========")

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

        print("\n========== 15. CLEANUP ==========")

        try:
            cleanup()

        except Exception as exc:
            record(
                f"Cleanup exception: {type(exc).__name__}: {exc}",
                False
            )

        print("\n========== 16. FINAL RESULTS ==========")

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

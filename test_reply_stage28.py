import asyncio
import getpass
import inspect
import json
import time

import httpx
import websockets

from database import get_conversation_messages


API_URL = "http://127.0.0.1:8002"
WS_URL = "ws://127.0.0.1:8002/ws"
FRONTEND_ORIGIN = "http://127.0.0.1:5500"


async def receive_event(websocket, expected_type, expected_content=None):

    deadline = time.monotonic() + 20

    while time.monotonic() < deadline:

        raw_event = await asyncio.wait_for(
            websocket.recv(),
            timeout=20
        )

        try:
            event = json.loads(raw_event)

        except json.JSONDecodeError:
            print(
                "IGNORED NON-JSON MESSAGE:",
                repr(raw_event)
            )
            continue

        if event.get("type") == "app_error":
            print("SERVER ERROR:", event)
            return event

        if (
            event.get("type") == expected_type
            and (
                expected_content is None
                or event.get("content") == expected_content
            )
        ):
            return event

    raise TimeoutError(
        f"Event {expected_type} not received."
    )


async def main():

    username = input("Username: ").strip()
    password = getpass.getpass("Password: ")
    target = input("Target username [testuser02]: ").strip()

    if not target:
        target = "testuser02"

    async with httpx.AsyncClient() as client:

        response = await client.post(
            f"{API_URL}/login",
            json={
                "username": username,
                "password": password
            },
            headers={
                "Origin": FRONTEND_ORIGIN
            }
        )

        print("Login status:", response.status_code)

        if response.status_code != 200:
            print("Login failed:", response.text)
            return

        cookie = "; ".join(
            f"{key}={value}"
            for key, value in client.cookies.items()
        )

    parameters = inspect.signature(
        websockets.connect
    ).parameters

    header_option = (
        "additional_headers"
        if "additional_headers" in parameters
        else "extra_headers"
    )

    options = {
        header_option: {
            "Cookie": cookie,
            "Origin": FRONTEND_ORIGIN
        }
    }

    unique = str(int(time.time()))

    base_text = f"REPLY_TEST_BASE_{unique}"
    reply_text = f"REPLY_TEST_REPLY_{unique}"
    invalid_text = f"REPLY_TEST_INVALID_{unique}"

    try:

        async with websockets.connect(
            WS_URL,
            **options
        ) as websocket:

            print("WebSocket connected.")

            # ارسال پیام پایه
            await websocket.send(json.dumps({
                "target": target,
                "message": base_text
            }))

            base_event = await receive_event(
                websocket,
                "message_sent",
                base_text
            )

            base_id = base_event["id"]
            conversation_id = base_event["conversation_id"]

            print("BASE MESSAGE ID:", base_id)
            print("CONVERSATION ID:", conversation_id)

            # ارسال Reply
            await websocket.send(json.dumps({
                "target": target,
                "message": reply_text,
                "reply_to_message_id": base_id
            }))

            reply_event = await receive_event(
                websocket,
                "message_sent",
                reply_text
            )

            print("REPLY MESSAGE ID:", reply_event["id"])
            print("REPLY TARGET ID:", reply_event.get("reply_to_message_id"))
            print("REPLY PREVIEW:", reply_event.get("reply_to_content"))

            if (
                reply_event.get("reply_to_message_id") != base_id
                or reply_event.get("reply_to_content") != base_text
            ):
                print("FAIL: Reply preview did not match.")
                return

            print("PASS: WebSocket Reply preview.")

            # بررسی دیتابیس
            history = await asyncio.to_thread(
                get_conversation_messages,
                conversation_id
            )

            stored_reply = next(
                (
                    message
                    for message in history
                    if message["id"] == reply_event["id"]
                ),
                None
            )

            if stored_reply is None:
                print("FAIL: Reply not found in history.")
                return

            print(
                "DATABASE REPLY ID:",
                stored_reply.get("reply_to_message_id")
            )

            print(
                "DATABASE REPLY CONTENT:",
                stored_reply.get("reply_to_content")
            )

            if (
                stored_reply.get("reply_to_message_id") == base_id
                and stored_reply.get("reply_to_content") == base_text
            ):
                print("PASS: Reply saved in database.")
            else:
                print("FAIL: Reply metadata mismatch in database.")
                return

            # آزمایش شناسه پیام مرجع نامعتبر
            await websocket.send(json.dumps({
                "target": target,
                "message": invalid_text,
                "reply_to_message_id": 999999999
            }))

            invalid_event = await receive_event(
                websocket,
                "app_error"
            )

            if invalid_event.get("type") == "app_error":
                print("PASS: Invalid reply target rejected.")

            print("TEST COMPLETE.")

    except Exception as error:

        print("TEST ERROR:", repr(error))


asyncio.run(main())

import asyncio
import getpass
import inspect
import json
import time
import base64

import httpx
import websockets

from database import get_conversation_messages


API_URL = "http://127.0.0.1:8002"
WS_URL = "ws://127.0.0.1:8002/ws"
ORIGIN = "http://127.0.0.1:5500"
GROUP_ID = 3


async def receive_event(ws, expected_type, expected_content=None):

    deadline = time.monotonic() + 20

    while time.monotonic() < deadline:

        raw = await asyncio.wait_for(ws.recv(), timeout=20)

        try:
            event = json.loads(raw)
        except json.JSONDecodeError:
            print("IGNORED NON-JSON:", repr(raw))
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

    raise TimeoutError(f"Event {expected_type} not received.")


async def main():

    username = input("Username: ").strip()
    password = getpass.getpass("Password: ")

    async with httpx.AsyncClient() as client:

        login = await client.post(
            f"{API_URL}/login",
            json={
                "username": username,
                "password": password
            },
            headers={"Origin": ORIGIN}
        )

        print("LOGIN:", login.status_code)

        if login.status_code != 200:
            print("LOGIN FAILED:", login.text)
            return

        cookie = "; ".join(
            f"{key}={value}"
            for key, value in client.cookies.items()
        )

        ws_parameters = inspect.signature(
            websockets.connect
        ).parameters

        header_name = (
            "additional_headers"
            if "additional_headers" in ws_parameters
            else "extra_headers"
        )

        ws_options = {
            header_name: {
                "Cookie": cookie,
                "Origin": ORIGIN
            }
        }

        unique = str(int(time.time()))

        base_text = f"GROUP_REPLY_BASE_{unique}"
        reply_text = f"GROUP_REPLY_TEST_{unique}"

        async with websockets.connect(
            WS_URL,
            **ws_options
        ) as ws:

            print("WEBSOCKET CONNECTED")

            # ارسال پیام پایه به گروه

            await ws.send(json.dumps({
                "type": "group_message",
                "conversation_id": GROUP_ID,
                "message": base_text
            }))

            base_event = await receive_event(
                ws,
                "message_sent",
                base_text
            )

            base_id = base_event["id"]

            print("GROUP BASE ID:", base_id)

            # ارسال Reply به پیام پایه

            await ws.send(json.dumps({
                "type": "group_message",
                "conversation_id": GROUP_ID,
                "message": reply_text,
                "reply_to_message_id": base_id
            }))

            reply_event = await receive_event(
                ws,
                "message_sent",
                reply_text
            )

            reply_id = reply_event["id"]

            print("GROUP REPLY ID:", reply_id)
            print(
                "GROUP REPLY TARGET:",
                reply_event.get("reply_to_message_id")
            )
            print(
                "GROUP REPLY PREVIEW:",
                reply_event.get("reply_to_content")
            )

            if (
                reply_event.get("reply_to_message_id") == base_id
                and reply_event.get("reply_to_content") == base_text
            ):
                print("PASS: GROUP WEBSOCKET REPLY")
            else:
                print("FAIL: GROUP REPLY PREVIEW")
                return

            # بررسی Reply نامعتبر

            await ws.send(json.dumps({
                "type": "group_message",
                "conversation_id": GROUP_ID,
                "message": "INVALID_GROUP_REPLY_TEST",
                "reply_to_message_id": 999999999
            }))

            invalid_event = await receive_event(
                ws,
                "app_error"
            )

            if invalid_event.get("type") == "app_error":
                print("PASS: INVALID GROUP REPLY REJECTED")

        # بررسی دیتابیس پیام گروهی

        history = await asyncio.to_thread(
            get_conversation_messages,
            GROUP_ID
        )

        stored_reply = next(
            (
                item
                for item in history
                if item["id"] == reply_id
            ),
            None
        )

        if (
            stored_reply
            and stored_reply.get("reply_to_message_id") == base_id
            and stored_reply.get("reply_to_content") == base_text
        ):
            print("PASS: GROUP REPLY DATABASE")
        else:
            print("FAIL: GROUP REPLY DATABASE")
            return

        # ساخت فایل PNG آزمایشی کوچک

        png_data = base64.b64decode(
            "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJ"
            "AAAADUlEQVQIHWP4z8DwHwAFgAI/ScL4AAAAAElFTkSuQmCC"
        )

        # ارسال فایل با Reply به پیام گروهی

        upload_response = await client.post(
            f"{API_URL}/upload/{GROUP_ID}",
            files={
                "upload": (
                    "reply_test.png",
                    png_data,
                    "image/png"
                )
            },
            data={
                "reply_to_message_id": str(reply_id)
            },
            headers={"Origin": ORIGIN}
        )

        print("UPLOAD HTTP STATUS:", upload_response.status_code)

        if upload_response.status_code != 200:
            print("UPLOAD FAILED:", upload_response.text)
            return

        upload_result = upload_response.json()

        attachment_message_id = upload_result.get("message_id")

        print(
            "ATTACHMENT MESSAGE ID:",
            attachment_message_id
        )

        print(
            "ATTACHMENT RESULT:",
            upload_result
        )

        # بررسی پیام پیوست در دیتابیس

        history = await asyncio.to_thread(
            get_conversation_messages,
            GROUP_ID
        )

        attachment_message = next(
            (
                item
                for item in history
                if item["id"] == attachment_message_id
            ),
            None
        )

        if attachment_message is None:
            print("FAIL: ATTACHMENT MESSAGE NOT FOUND")
            return

        print(
            "ATTACHMENT REPLY TARGET:",
            attachment_message.get("reply_to_message_id")
        )

        print(
            "ATTACHMENT REPLY PREVIEW:",
            attachment_message.get("reply_to_content")
        )

        if (
            attachment_message.get("reply_to_message_id") == reply_id
            and attachment_message.get("reply_to_content") == reply_text
        ):
            print("PASS: ATTACHMENT REPLY DATABASE")
        else:
            print("FAIL: ATTACHMENT REPLY METADATA")
            return

        print("\nALL GROUP AND ATTACHMENT TESTS PASSED.")


asyncio.run(main())

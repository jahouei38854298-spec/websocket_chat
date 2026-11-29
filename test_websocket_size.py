import asyncio
import getpass
import inspect
import httpx
import websockets


async def main():

    username = input("Username: ")
    password = getpass.getpass("Password: ")

    http_url = "http://127.0.0.1:8002"
    ws_url = "ws://127.0.0.1:8002/ws"

    # ورود به حساب آزمایشی و دریافت کوکی نشست
    async with httpx.AsyncClient() as client:

        response = await client.post(
            f"{http_url}/login",
            json={
                "username": username,
                "password": password
            },
            headers={
                "Origin": "http://127.0.0.1:5500"
            }
        )

        print("Login status:", response.status_code)

        if response.status_code != 200:
            print("Login failed:", response.text)
            return

        cookie_header = "; ".join(
            f"{key}={value}"
            for key, value in client.cookies.items()
        )

    print("Login successful.")

    # هدرهای احراز هویت و Origin
    headers = {
        "Cookie": cookie_header,
        "Origin": "http://127.0.0.1:5500"
    }

    # سازگاری با نسخه‌های مختلف کتابخانه websockets
    parameters = inspect.signature(websockets.connect).parameters

    header_option = (
        "additional_headers"
        if "additional_headers" in parameters
        else "extra_headers"
    )

    connection_options = {
        "max_size": None,
        header_option: headers
    }

    try:
        async with websockets.connect(
            ws_url,
            **connection_options
        ) as websocket:

            print("WebSocket connected successfully.")

            large_message = "x" * 65537

            print("Sending message size:", len(large_message), "bytes")

            try:
                await websocket.send(large_message)

                response = await asyncio.wait_for(
                    websocket.recv(),
                    timeout=5
                )

                print("Unexpected response:", response)

            except websockets.exceptions.ConnectionClosed as error:

                print("Connection closed.")
                print("Close code:", error.code)
                print("Close reason:", error.reason)

                if error.code == 1009:
                    print("PASS: Oversized message rejected.")

                else:
                    print("CHECK: Unexpected close code.")

            except asyncio.TimeoutError:
                print("CHECK: No response within 5 seconds.")

    except Exception as error:
        print("Connection error:", repr(error))


asyncio.run(main())

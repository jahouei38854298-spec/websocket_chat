import asyncio
import getpass
import inspect
import json

import httpx
import websockets


async def main():

    username = input("Username: ")
    password = getpass.getpass("Password: ")

    async with httpx.AsyncClient() as client:

        response = await client.post(
            "http://127.0.0.1:8002/login",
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
            "Origin": "http://127.0.0.1:5500"
        }
    }

    try:
        async with websockets.connect(
            "ws://127.0.0.1:8002/ws",
            **options
        ) as websocket:

            print("WebSocket connected.")

            for i in range(1, 122):

                message = {
                    "type": "typing",
                    "receiver": "testuser02",
                    "is_typing": True
                }

                await websocket.send(
                    json.dumps(message)
                )

                if i % 20 == 0:
                    print(f"Sent {i} messages.")

            print("All messages sent; waiting for closure.")

            try:
                while True:
                    response = await asyncio.wait_for(
                        websocket.recv(),
                        timeout=10
                    )
                    print("Server event received.")

            except websockets.exceptions.ConnectionClosed as error:
                print("Connection closed.")
                print("Close code:", error.code)
                print("Close reason:", error.reason)

                if error.code == 1008:
                    print("PASS: WebSocket rate limit works.")
                else:
                    print("CHECK: Unexpected close code.")

            except asyncio.TimeoutError:
                print("CHECK: Connection remained open for 10 seconds.")

    except websockets.exceptions.ConnectionClosed as error:
        print("Connection closed:", error.code, error.reason)

    except Exception as error:
        print("Test error:", repr(error))


asyncio.run(main())

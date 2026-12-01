
import asyncio

from main import connected_clients, send_to_user


class FakeWebSocket:

    def __init__(self, error=None):
        self.error = error
        self.messages = []

    async def send_text(self, message):

        if self.error:
            raise self.error

        self.messages.append(message)


async def run_tests():

    username = "qa_fake_user_3193"

    passed = 0
    failed = 0

    def check(name, condition):

        nonlocal passed, failed

        if condition:
            passed += 1
            print(f"PASS: {name}")
        else:
            failed += 1
            print(f"FAIL: {name}")

    try:

        # TEST 1: RuntimeError connection cleanup

        broken_runtime = FakeWebSocket(
            RuntimeError("Connection is closed")
        )

        broken_os = FakeWebSocket(
            OSError("Socket is unavailable")
        )

        healthy = FakeWebSocket()

        connected_clients[username] = {
            id(broken_runtime): broken_runtime,
            id(broken_os): broken_os,
            id(healthy): healthy,
        }

        successful = await send_to_user(
            username,
            {"type": "qa_test", "message": "hello"}
        )

        current = connected_clients.get(username, {})

        check(
            "Only healthy connection receives the message",
            successful == 1 and len(healthy.messages) == 1
        )

        check(
            "RuntimeError connection is removed",
            id(broken_runtime) not in current
        )

        check(
            "OSError connection is removed",
            id(broken_os) not in current
        )

        check(
            "Healthy connection remains registered",
            current.get(id(healthy)) is healthy
        )

        # TEST 2: All connections broken

        connected_clients[username] = {
            id(broken_runtime): broken_runtime,
            id(broken_os): broken_os,
        }

        successful = await send_to_user(
            username,
            {"type": "qa_test", "message": "second"}
        )

        current = connected_clients.get(username, {})

        check(
            "Zero successful sends when all connections fail",
            successful == 0
        )

        check(
            "All failed connections are removed",
            len(current) == 0
        )

    finally:

        connected_clients.pop(username, None)

    print()
    print(f"TOTAL: {passed + failed}")
    print(f"PASS: {passed}")
    print(f"FAIL: {failed}")

    if failed:
        raise SystemExit(1)

    print("RESULT: ALL TESTS PASSED")


if __name__ == "__main__":
    asyncio.run(run_tests())

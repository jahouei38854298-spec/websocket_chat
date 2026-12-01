import database
from unittest.mock import patch


class FakeCursor:

    def __init__(self, fail=False, rowcount=1):
        self.fail = fail
        self.rowcount = rowcount
        self.execute_count = 0

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        return False

    def execute(self, query, params):
        self.execute_count += 1

        if self.fail:
            raise RuntimeError("Simulated database error")


class FakeConnection:

    def __init__(self, fail=False, rowcount=1):
        self.fake_cursor = FakeCursor(fail, rowcount)
        self.commit_count = 0
        self.rollback_count = 0
        self.close_count = 0

    def cursor(self):
        return self.fake_cursor

    def commit(self):
        self.commit_count += 1

    def rollback(self):
        self.rollback_count += 1

    def close(self):
        self.close_count += 1


passed = 0
failed = 0


def check(name, condition):

    global passed, failed

    if condition:
        print(f"PASS: {name}")
        passed += 1
    else:
        print(f"FAIL: {name}")
        failed += 1


print("\n========== TEST 1: DELIVERY SUCCESS ==========")

connection = FakeConnection()

with patch.object(database, "get_connection", return_value=connection):
    result = database.mark_message_delivered(100, 200)

check("Delivery returns True", result is True)
check("Delivery commits once", connection.commit_count == 1)
check("Delivery does not rollback", connection.rollback_count == 0)
check("Delivery closes connection", connection.close_count == 1)


print("\n========== TEST 2: READ SUCCESS ==========")

connection = FakeConnection(rowcount=1)

with patch.object(database, "get_connection", return_value=connection):
    result = database.mark_message_read(100, 200)

check("Read returns True", result is True)
check("Read commits once", connection.commit_count == 1)
check("Read closes connection", connection.close_count == 1)


print("\n========== TEST 3: READ WITH ZERO ROWS ==========")

connection = FakeConnection(rowcount=0)

with patch.object(database, "get_connection", return_value=connection):
    result = database.mark_message_read(100, 200)

check("Zero affected rows returns False", result is False)
check("Zero-row operation commits", connection.commit_count == 1)
check("Zero-row operation closes connection", connection.close_count == 1)


print("\n========== TEST 4: DELIVERY FAILURE ==========")

connection = FakeConnection(fail=True)

try:
    with patch.object(database, "get_connection", return_value=connection):
        database.mark_message_delivered(100, 200)
except RuntimeError:
    error_received = True
else:
    error_received = False

check("Delivery error propagates", error_received)
check("Delivery failure rolls back", connection.rollback_count == 1)
check("Delivery failure does not commit", connection.commit_count == 0)
check("Delivery failure closes connection", connection.close_count == 1)


print("\n========== TEST 5: READ FAILURE ==========")

connection = FakeConnection(fail=True)

try:
    with patch.object(database, "get_connection", return_value=connection):
        database.mark_message_read(100, 200)
except RuntimeError:
    error_received = True
else:
    error_received = False

check("Read error propagates", error_received)
check("Read failure rolls back", connection.rollback_count == 1)
check("Read failure does not commit", connection.commit_count == 0)
check("Read failure closes connection", connection.close_count == 1)


print("\n========== TEST 6: CONNECTION TIMEOUT SETTINGS ==========")

fake_result = object()

with patch.object(database.pymysql, "connect", return_value=fake_result) as mocked:

    result = database.get_connection()

    kwargs = mocked.call_args.kwargs

check("Connection result is returned", result is fake_result)
check(
    "Connect timeout is passed",
    kwargs.get("connect_timeout") == database.DB_CONNECT_TIMEOUT
)
check(
    "Read timeout is passed",
    kwargs.get("read_timeout") == database.DB_READ_TIMEOUT
)
check(
    "Write timeout is passed",
    kwargs.get("write_timeout") == database.DB_WRITE_TIMEOUT
)


print("\n========== FINAL RESULTS ==========")
print(f"TOTAL: {passed + failed}")
print(f"PASS: {passed}")
print(f"FAIL: {failed}")

if failed == 0:
    print("RESULT: ALL TESTS PASSED")
else:
    print("RESULT: SOME TESTS FAILED")
    raise SystemExit(1)

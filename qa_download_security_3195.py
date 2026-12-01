import asyncio
import tempfile

from pathlib import Path
from unittest.mock import patch

from fastapi import HTTPException
from starlette.requests import Request

import main


PASS = 0
FAIL = 0


def check(name, condition):
    global PASS, FAIL

    if condition:
        PASS += 1
        print(f"PASS: {name}")
    else:
        FAIL += 1
        print(f"FAIL: {name}")


def make_request(user_id=1, username="qa_download_user"):
    scope = {
        "type": "http",
        "method": "GET",
        "path": "/attachments/99001",
        "headers": [],
        "query_string": b"",
        "server": ("testserver", 80),
        "client": ("127.0.0.1", 12345),
        "scheme": "http",
        "session": {}
    }

    if user_id is not None:
        scope["session"] = {
            "user_id": user_id,
            "username": username
        }

    return Request(scope)


def base_attachment(**changes):
    data = {
        "id": 99001,
        "original_name": "qa_file.txt",
        "stored_name": "qa_download_3195.txt",
        "mime_type": "text/plain",
        "file_size": 10,
        "conversation_id": 99001,
        "is_available": True
    }

    data.update(changes)
    return data


async def call_download(attachment, member=True, request=None):
    if request is None:
        request = make_request()

    with (
        patch.object(
            main,
            "get_user_by_username",
            return_value={"id": 1}
        ),
        patch.object(
            main,
            "get_attachment_for_download",
            return_value=attachment
        ),
        patch.object(
            main,
            "is_conversation_member",
            return_value=member
        )
    ):
        return await main.download_attachment(99001, request)


async def expect_status(name, expected_status, attachment, member=True):
    try:
        await call_download(attachment, member)
        check(name, False)
    except HTTPException as error:
        check(name, error.status_code == expected_status)


async def run_tests():
    global PASS, FAIL

    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp)
        main.UPLOAD_DIR = root

        valid_file = root / "qa_download_3195.txt"
        valid_file.write_text("QA DOWNLOAD", encoding="utf-8")

        print("\n========== TEST 1: AUTHENTICATION ==========")

        try:
            await main.download_attachment(
                99001,
                make_request(user_id=None)
            )
            check("Unauthenticated request is rejected", False)
        except HTTPException as error:
            check(
                "Unauthenticated request returns 401",
                error.status_code == 401
            )

        try:
            with patch.object(
                main,
                "get_user_by_username",
                return_value={"id": 2}
            ):
                await main.download_attachment(
                    99001,
                    make_request(user_id=1)
                )
            check("Mismatched session is rejected", False)
        except HTTPException as error:
            check(
                "Mismatched session returns 401",
                error.status_code == 401
            )

        print("\n========== TEST 2: ACCESS CONTROL ==========")

        await expect_status(
            "Missing attachment returns 404",
            404,
            None
        )

        await expect_status(
            "Non-member receives same 404 response",
            404,
            base_attachment(),
            member=False
        )

        await expect_status(
            "Expired or deleted attachment returns 410",
            410,
            base_attachment(is_available=False)
        )

        print("\n========== TEST 3: FILE PATH SECURITY ==========")

        await expect_status(
            "Path traversal filename is rejected",
            404,
            base_attachment(stored_name="../outside.txt")
        )

        outside_file = root.parent / "qa_download_outside_3195.txt"
        outside_file.write_text("OUTSIDE", encoding="utf-8")

        try:
            link_path = root / "qa_symlink_3195.txt"

            try:
                link_path.symlink_to(outside_file)

                await expect_status(
                    "Symbolic link is rejected",
                    404,
                    base_attachment(
                        stored_name=link_path.name
                    )
                )

            except (OSError, NotImplementedError):
                print("SKIP: Symbolic link is not supported here")

        finally:
            outside_file.unlink(missing_ok=True)

        await expect_status(
            "Missing physical file returns 404",
            404,
            base_attachment(
                stored_name="file_that_does_not_exist_3195.txt"
            )
        )

        print("\n========== TEST 4: VALID DOWNLOAD ==========")

        try:
            response = await call_download(base_attachment())

            check(
                "Valid member receives FileResponse",
                isinstance(response, main.FileResponse)
            )

            check(
                "Private no-store cache header exists",
                response.headers.get("cache-control")
                == "private, no-store"
            )

            check(
                "Original filename is used in response",
                "qa_file.txt" in response.headers.get(
                    "content-disposition", ""
                )
            )

        except Exception as error:
            print(
                f"Unexpected valid-download error: "
                f"{type(error).__name__}: {error}"
            )
            check("Valid download completes", False)

    print("\n========== FINAL RESULTS ==========")
    print(f"PASS: {PASS}")
    print(f"FAIL: {FAIL}")
    print(f"TOTAL: {PASS + FAIL}")

    if FAIL:
        print("RESULT: TESTS FAILED")
    else:
        print("RESULT: ALL TESTS PASSED")


if __name__ == "__main__":
    asyncio.run(run_tests())

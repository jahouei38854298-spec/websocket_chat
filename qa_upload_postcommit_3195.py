import asyncio
import io
import tempfile
from pathlib import Path
from unittest.mock import patch

from PIL import Image
from starlette.requests import Request
from starlette.datastructures import Headers, UploadFile

import main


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


def make_request(user_id=90001, username="qa_upload_3195"):
    return Request({
        "type": "http",
        "method": "POST",
        "path": "/qa",
        "headers": [],
        "query_string": b"",
        "session": {
            "user_id": user_id,
            "username": username
        }
    })


def make_png():
    image = Image.new("RGB", (20, 20), (120, 80, 200))
    buffer = io.BytesIO()
    image.save(buffer, format="PNG")
    buffer.seek(0)
    return buffer


async def test_profile_image_old_file_removal_failure():

    print("\n========== TEST 1: PROFILE IMAGE ==========")

    with tempfile.TemporaryDirectory() as temp_dir:

        directory = Path(temp_dir)

        old_file = directory / "old.jpg"
        old_file.write_bytes(b"OLD PROFILE IMAGE")

        original_unlink = Path.unlink
        updated_names = []

        def controlled_unlink(path, *args, **kwargs):

            if Path(path) == old_file:
                raise PermissionError("QA simulated permission error")

            return original_unlink(path, *args, **kwargs)

        def fake_update(user_id, filename):

            updated_names.append(filename)

            new_file = directory / filename

            check(
                "New image exists when database update runs",
                new_file.is_file()
            )

            return True

        upload = UploadFile(
            file=make_png(),
            filename="qa_profile.png"
        )

        with (
            patch.object(main, "PROFILE_IMAGE_DIR", directory),
            patch.object(
                main,
                "get_user_by_username",
                return_value={
                    "id": 90001,
                    "username": "qa_upload_3195",
                    "profile_image": "old.jpg"
                }
            ),
            patch.object(
                main,
                "get_user_profile_image",
                return_value="old.jpg"
            ),
            patch.object(
                main,
                "update_user_profile_image",
                side_effect=fake_update
            ),
            patch.object(main, "get_client_ip", return_value="127.0.0.1"),
            patch.object(main, "check_rate_limit", return_value=False),
            patch.object(Path, "unlink", new=controlled_unlink)
        ):

            response = await main.upload_profile_image(
                make_request(),
                upload
            )

        check(
            "Profile upload returns success",
            response.get("success") is True
        )

        check(
            "Database update was attempted",
            len(updated_names) == 1
        )

        new_file = (
            directory / updated_names[0]
            if updated_names else None
        )

        check(
            "New profile image remains available",
            new_file is not None and new_file.is_file()
        )

        check(
            "Old image remains after simulated deletion failure",
            old_file.is_file()
        )


async def test_attachment_notification_failure():

    print("\n========== TEST 2: ATTACHMENT ==========")

    with tempfile.TemporaryDirectory() as temp_dir:

        directory = Path(temp_dir)

        saved_records = []

        def fake_save(
            user_id,
            conversation_id,
            message_content,
            original_name,
            stored_name,
            mime_type,
            file_size,
            reply_to_message_id
        ):

            saved_records.append({
                "user_id": user_id,
                "conversation_id": conversation_id,
                "stored_name": stored_name,
                "file_size": file_size
            })

            return {
                "message_id": 99001,
                "attachment_id": 99002
            }

        def fail_reply_preview(*args, **kwargs):
            raise RuntimeError("QA notification preparation failure")

        upload = UploadFile(
            file=io.BytesIO(
                bytes.fromhex("89504e470d0a1a0a")
                + b"QA_TEST_IMAGE_DATA"
            ),
            filename="qa_attachment.png",
            headers=Headers({
                "content-type": "image/png"
            })
        )

        with (
            patch.object(main, "UPLOAD_DIR", directory),
            patch.object(
                main,
                "get_user_by_username",
                return_value={
                    "id": 90001,
                    "username": "qa_upload_3195",
                    "full_name": "QA User",
                    "profile_image": None
                }
            ),
            patch.object(
                main,
                "is_conversation_member",
                return_value=True
            ),
            patch.object(main, "get_client_ip", return_value="127.0.0.1"),
            patch.object(main, "check_rate_limit", return_value=False),
            patch.object(
                main,
                "save_message_with_attachment",
                side_effect=fake_save
            ),
            patch.object(
                main,
                "get_reply_preview",
                side_effect=fail_reply_preview
            )
        ):

            response = await main.upload_attachment(
                90002,
                make_request(),
                upload,
                None
            )

        check(
            "Attachment upload returns success",
            response.get("success") is True
        )

        check(
            "Message and attachment save was attempted",
            len(saved_records) == 1
        )

        check(
            "Returned message ID is correct",
            response.get("message_id") == 99001
        )

        attachment = response.get("attachment", {})

        check(
            "Returned attachment metadata is correct",
            attachment.get("id") == 99002
            and attachment.get("original_name") == "qa_attachment.png"
        )

        stored_file = (
            directory / saved_records[0]["stored_name"]
            if saved_records else None
        )

        check(
            "Stored attachment file remains available",
            stored_file is not None and stored_file.is_file()
        )

        check(
            "Temporary .part file was moved successfully",
            not list(directory.glob("*.part"))
        )


async def main_test():

    await test_profile_image_old_file_removal_failure()
    await test_attachment_notification_failure()

    print("\n========== FINAL RESULTS ==========")
    print(f"TOTAL: {passed + failed}")
    print(f"PASS: {passed}")
    print(f"FAIL: {failed}")

    if failed:
        print("RESULT: QA FAILED")
        raise SystemExit(1)

    print("RESULT: ALL TESTS PASSED")


if __name__ == "__main__":
    asyncio.run(main_test())

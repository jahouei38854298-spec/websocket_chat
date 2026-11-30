import uuid

from database import (
    get_connection,
    get_private_conversation,
    delete_expired_messages_with_attachments,
)

USER1_ID = 4
USER2_ID = 5

conversation_id = get_private_conversation(USER1_ID, USER2_ID)
if conversation_id is None:
    raise RuntimeError("Test users have no private conversation.")

tag = uuid.uuid4().hex[:12]
expired_id = None
valid_id = None
passed = 0
failed = 0


def record(name, ok, detail=""):
    global passed, failed
    print(
        f"{'PASS' if ok else 'FAIL'}: {name}"
        + (f" — {detail}" if detail else "")
    )
    passed += int(ok)
    failed += int(not ok)


# ساخت داده‌های اختصاصی تست
connection = get_connection()

try:
    with connection.cursor() as cursor:

        cursor.execute(
            """
            INSERT INTO messages
                (sender_id, conversation_id, content, expires_at)
            VALUES
                (%s, %s, %s, DATE_SUB(NOW(), INTERVAL 1 MINUTE))
            """,
            (USER1_ID, conversation_id, f"QA3179-expired-{tag}"),
        )
        expired_id = cursor.lastrowid

        cursor.execute(
            """
            INSERT INTO messages
                (sender_id, conversation_id, content, expires_at)
            VALUES
                (%s, %s, %s, DATE_ADD(NOW(), INTERVAL 1 DAY))
            """,
            (USER1_ID, conversation_id, f"QA3179-valid-{tag}"),
        )
        valid_id = cursor.lastrowid

        cursor.execute(
            """
            INSERT INTO message_receipts
                (message_id, user_id, delivered_at, read_at)
            VALUES
                (%s, %s, NOW(), NOW())
            """,
            (expired_id, USER2_ID),
        )

        cursor.execute(
            """
            INSERT INTO message_attachments
                (message_id, original_name, stored_name,
                 mime_type, file_size)
            VALUES
                (%s, %s, %s, %s, %s)
            """,
            (
                expired_id,
                f"qa-{tag}.txt",
                f"qa-no-real-file-{tag}.txt",
                "text/plain",
                10,
            ),
        )

    connection.commit()

except Exception:
    connection.rollback()
    raise

finally:
    connection.close()


try:

    # بررسی وجود داده‌های تست پیش از Cleanup
    connection = get_connection()

    try:
        with connection.cursor() as cursor:

            cursor.execute(
                "SELECT COUNT(*) FROM message_receipts WHERE message_id=%s",
                (expired_id,),
            )
            receipts_before = cursor.fetchone()[0]

            cursor.execute(
                "SELECT COUNT(*) FROM message_attachments WHERE message_id=%s",
                (expired_id,),
            )
            attachments_before = cursor.fetchone()[0]

            cursor.execute(
                "SELECT COUNT(*) FROM messages WHERE id=%s",
                (valid_id,),
            )
            valid_before = cursor.fetchone()[0]

        record(
            "Expired message has receipt",
            receipts_before == 1,
            str(receipts_before),
        )

        record(
            "Expired message has attachment row",
            attachments_before == 1,
            str(attachments_before),
        )

        record(
            "Valid control message exists",
            valid_before == 1,
            str(valid_before),
        )

    finally:
        connection.close()


    # اجرای تابع واقعی Cleanup
    deleted_count, stored_names = (
        delete_expired_messages_with_attachments()
    )

    fake_name = f"qa-no-real-file-{tag}.txt"

    record(
        "Cleanup deletes expired messages",
        deleted_count >= 1,
        f"deleted_count={deleted_count}",
    )

    record(
        "Cleanup returns fake attachment name",
        fake_name in stored_names,
        f"found={fake_name in stored_names}",
    )


    # بررسی Cascade و پیام معتبر
    connection = get_connection()

    try:
        with connection.cursor() as cursor:

            cursor.execute(
                "SELECT COUNT(*) FROM messages WHERE id=%s",
                (expired_id,),
            )
            expired_exists = cursor.fetchone()[0]

            cursor.execute(
                "SELECT COUNT(*) FROM message_receipts WHERE message_id=%s",
                (expired_id,),
            )
            receipt_count = cursor.fetchone()[0]

            cursor.execute(
                "SELECT COUNT(*) FROM message_attachments WHERE message_id=%s",
                (expired_id,),
            )
            attachment_count = cursor.fetchone()[0]

            cursor.execute(
                "SELECT COUNT(*) FROM messages WHERE id=%s",
                (valid_id,),
            )
            valid_exists = cursor.fetchone()[0]

        record(
            "Expired message physically deleted",
            expired_exists == 0,
            str(expired_exists),
        )

        record(
            "Receipt Cascade deletion",
            receipt_count == 0,
            str(receipt_count),
        )

        record(
            "Attachment metadata Cascade deletion",
            attachment_count == 0,
            str(attachment_count),
        )

        record(
            "Valid message survives Cleanup",
            valid_exists == 1,
            str(valid_exists),
        )

    finally:
        connection.close()


finally:

    # حذف فقط پیام‌های باقی‌مانده متعلق به همین تست
    ids = [i for i in (expired_id, valid_id) if i is not None]

    if ids:

        connection = get_connection()

        try:
            with connection.cursor():

                placeholders = ",".join(["%s"] * len(ids))

                cursor = connection.cursor()

                cursor.execute(
                    f"DELETE FROM messages WHERE id IN ({placeholders})",
                    ids,
                )

            connection.commit()

        except Exception:
            connection.rollback()
            raise

        finally:
            connection.close()


print(f"\nQA 31.7.9 RESULT: {passed} PASS / {failed} FAIL")

if failed:
    raise SystemExit(1)

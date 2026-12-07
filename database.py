
import pymysql

from config import (
    DB_HOST,
    DB_PORT,
    DB_NAME,
    DB_USER,
    DB_PASSWORD,
    DB_CONNECT_TIMEOUT,
    DB_READ_TIMEOUT,
    DB_WRITE_TIMEOUT,
)


# ایجاد اتصال به دیتابیس
def get_connection():

    return pymysql.connect(
        host=DB_HOST,
        port=DB_PORT,
        user=DB_USER,
        password=DB_PASSWORD,
        database=DB_NAME,
        charset="utf8mb4",
        autocommit=False,
        connect_timeout=DB_CONNECT_TIMEOUT,
        read_timeout=DB_READ_TIMEOUT,
        write_timeout=DB_WRITE_TIMEOUT
    )


class ConversationMembershipError(ValueError):
    """Raised when a sender is not a member of the conversation."""


def _lock_conversation_and_require_member(cursor, conversation_id, user_id):
    """
    Serialize message creation against membership changes.

    Group membership mutations lock the conversation row first.
    Message creation follows the same lock order.
    """

    cursor.execute(
        """
        SELECT id
        FROM conversations
        WHERE id = %s
        FOR UPDATE
        """,
        (conversation_id,)
    )

    conversation = cursor.fetchone()

    if conversation is None:
        raise ConversationMembershipError(
            "گفت‌وگو وجود ندارد یا دسترسی به آن مجاز نیست."
        )

    cursor.execute(
        """
        SELECT 1
        FROM conversation_members
        WHERE conversation_id = %s
          AND user_id = %s
        FOR UPDATE
        """,
        (conversation_id, user_id)
    )

    if cursor.fetchone() is None:
        raise ConversationMembershipError(
            "عضویت شما در این گفت‌وگو تأیید نشد."
        )


# دریافت شناسه کاربر با نام کاربری
def get_user_id(username):

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                SELECT id
                FROM users
                WHERE username = %s
                """,
                (username,)
            )

            result = cursor.fetchone()

            if result is None:
                return None

            return result[0]

    finally:

        connection.close()


# ثبت‌نام کاربر جدید
def register_user(username, password_hash, full_name):

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                INSERT INTO users
                (username, password_hash, full_name)
                VALUES (%s, %s, %s)
                """,
                (username, password_hash, full_name)
            )

            connection.commit()

            return cursor.lastrowid

    except Exception:

        connection.rollback()

        raise

    finally:

        connection.close()


# دریافت نسخه فعلی نشست کاربر
def get_user_session_version(user_id):

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                SELECT session_version
                FROM users
                WHERE id = %s
                """,
                (user_id,)
            )

            result = cursor.fetchone()

            return result[0] if result else None

    finally:

        connection.close()


# دریافت اطلاعات کاربر با نام کاربری
# دریافت وضعیت احراز هویت کاربر از دیتابیس
def get_user_auth_state(user_id):

    connection = get_connection()

    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT session_version, role, account_status
                FROM users
                WHERE id = %s
                """,
                (user_id,)
            )

            result = cursor.fetchone()

            if result is None:
                return None

            return {
                "session_version": result[0],
                "role": result[1],
                "account_status": result[2]
            }

    finally:
        connection.close()


def get_user_by_username(username):

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                SELECT
                    id,
                    username,
                    password_hash,
                    full_name,
                    profile_image,
                    session_version,
                    role,
                    account_status
                FROM users
                WHERE username = %s
                """,
                (username,)
            )

            result = cursor.fetchone()

            if result is None:
                return None

            return {
                "id": result[0],
                "username": result[1],
                "password_hash": result[2],
                "full_name": result[3],
                "profile_image": result[4],
                "session_version": result[5],
                "role": result[6],
                "account_status": result[7]
            }

    finally:

        connection.close()




# دریافت فهرست تمام کاربران ثبت‌نام‌شده همراه آخرین بازدید
def update_user_full_name(user_id, full_name):

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                UPDATE users
                SET full_name = %s
                WHERE id = %s
                """,
                (full_name, user_id)
            )

            connection.commit()

            return cursor.rowcount == 1

    except Exception:

        connection.rollback()

        raise

    finally:

        connection.close()



# تغییر رمز عبور و باطل‌سازی نشست‌های قبلی در یک تراکنش
def update_user_password_hash(user_id, password_hash):

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                UPDATE users
                SET
                    password_hash = %s,
                    session_version = session_version + 1
                WHERE id = %s
                """,
                (password_hash, user_id)
            )

            if cursor.rowcount != 1:
                connection.rollback()
                return None

            cursor.execute(
                """
                SELECT session_version
                FROM users
                WHERE id = %s
                """,
                (user_id,)
            )

            result = cursor.fetchone()

            if result is None:
                connection.rollback()
                return None

            new_version = result[0]
            connection.commit()

            return new_version

    except Exception:

        connection.rollback()
        raise

    finally:

        connection.close()


# افزایش نسخه نشست برای خروج از همه نشست‌های قبلی
def increment_user_session_version(user_id):

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                UPDATE users
                SET session_version = session_version + 1
                WHERE id = %s
                """,
                (user_id,)
            )

            if cursor.rowcount != 1:
                connection.rollback()
                return None

            cursor.execute(
                """
                SELECT session_version
                FROM users
                WHERE id = %s
                """,
                (user_id,)
            )

            result = cursor.fetchone()

            if result is None:
                connection.rollback()
                return None

            new_version = result[0]
            connection.commit()

            return new_version

    except Exception:

        connection.rollback()
        raise

    finally:

        connection.close()



def get_all_users():

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                SELECT
                    id,
                    username,
                    full_name,
                    last_seen,
                    profile_image,
                    role,
                    account_status
                FROM users
                ORDER BY username
                """
            )

            results = cursor.fetchall()

            users = []

            for row in results:

                users.append({
                    "id": row[0],
                    "username": row[1],
                    "full_name": row[2],
                    "last_seen": row[3],
                    "profile_image": row[4],
                    "role": row[5],
                    "account_status": row[6]
                })

            return users

    finally:

        connection.close()


# ثبت زمان آخرین بازدید کاربر
def update_last_seen(username):

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                UPDATE users
                SET last_seen = NOW()
                WHERE username = %s
                """,
                (username,)
            )

        connection.commit()

    except Exception:

        connection.rollback()

        raise

    finally:

        connection.close()




# پیدا کردن گفت‌وگوی خصوصی بین دو کاربر
def get_private_conversation(user1_id, user2_id):

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                SELECT c.id
                FROM conversations AS c

                JOIN conversation_members AS cm1
                    ON c.id = cm1.conversation_id

                JOIN conversation_members AS cm2
                    ON c.id = cm2.conversation_id

                WHERE c.conversation_type = 'private'
                  AND cm1.user_id = %s
                  AND cm2.user_id = %s

                LIMIT 1
                """,
                (user1_id, user2_id)
            )

            result = cursor.fetchone()

            if result is None:
                return None

            return result[0]

    finally:

        connection.close()





# پیدا کردن یا ساخت گفت‌وگوی خصوصی بین دو کاربر
def get_or_create_private_conversation(user1_id, user2_id):

    if user1_id == user2_id:
        raise ValueError("Private conversation requires two different users.")

    # ترتیب ثابت شناسه‌ها برای جلوگیری از Deadlock
    user_ids = sorted((user1_id, user2_id))

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            # قفل کردن ردیف‌های هر دو کاربر
            cursor.execute(
                """
                SELECT id
                FROM users
                WHERE id IN (%s, %s)
                ORDER BY id
                FOR UPDATE
                """,
                tuple(user_ids)
            )

            locked_users = cursor.fetchall()

            if len(locked_users) != 2:
                raise ValueError("One or both users do not exist.")

            # بررسی وجود گفت‌وگوی خصوصی پس از گرفتن قفل‌ها
            cursor.execute(
                """
                SELECT c.id
                FROM conversations AS c

                JOIN conversation_members AS cm1
                    ON c.id = cm1.conversation_id

                JOIN conversation_members AS cm2
                    ON c.id = cm2.conversation_id

                WHERE c.conversation_type = 'private'
                  AND cm1.user_id = %s
                  AND cm2.user_id = %s

                LIMIT 1
                """,
                (user_ids[0], user_ids[1])
            )

            result = cursor.fetchone()

            if result is not None:

                connection.commit()
                return result[0]

            # ساخت گفت‌وگوی خصوصی
            cursor.execute(
                """
                INSERT INTO conversations (conversation_type)
                VALUES ('private')
                """
            )

            conversation_id = cursor.lastrowid

            # افزودن هر دو کاربر به گفت‌وگو
            cursor.execute(
                """
                INSERT INTO conversation_members
                    (conversation_id, user_id)
                VALUES
                    (%s, %s),
                    (%s, %s)
                """,
                (
                    conversation_id,
                    user_ids[0],
                    conversation_id,
                    user_ids[1]
                )
            )

            connection.commit()

            return conversation_id

    except Exception:

        connection.rollback()
        raise

    finally:

        connection.close()
def is_conversation_member(user_id, conversation_id):

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                SELECT id
                FROM conversation_members
                WHERE user_id = %s
                  AND conversation_id = %s
                LIMIT 1
                """,
                (user_id, conversation_id)
            )

            result = cursor.fetchone()

            return result is not None

    finally:

        connection.close()



# دریافت تمام اعضای یک گفت‌وگو
def get_conversation_members(conversation_id):

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                SELECT
                    users.id,
                    users.username,
                    users.full_name
                FROM conversation_members

                JOIN users
                    ON conversation_members.user_id = users.id

                WHERE conversation_members.conversation_id = %s

                ORDER BY users.username
                """,
                (conversation_id,)
            )

            results = cursor.fetchall()

            members = []

            for row in results:

                members.append({
                    "user_id": row[0],
                    "username": row[1],
                    "full_name": row[2]
                })

            return members

    finally:

        connection.close()




# اعتبارسنجی پیام اصلی برای Reply
def validate_reply_target(cursor, conversation_id, reply_to_message_id):

    if reply_to_message_id is None:
        return

    if (
        not isinstance(reply_to_message_id, int)
        or isinstance(reply_to_message_id, bool)
        or reply_to_message_id <= 0
    ):
        raise ValueError("شناسه پیام اصلی برای Reply معتبر نیست.")

    cursor.execute(
        """
        SELECT id
        FROM messages
        WHERE id = %s
          AND conversation_id = %s
          AND deleted_at IS NULL
          AND expires_at > NOW()
        LIMIT 1
        """,
        (reply_to_message_id, conversation_id)
    )

    if cursor.fetchone() is None:
        raise ValueError(
            "پیام اصلی پیدا نشد، حذف شده یا منقضی شده است."
        )



def get_reply_preview(conversation_id, reply_to_message_id):

    if reply_to_message_id is None:
        return {
            "reply_to_message_id": None,
            "reply_to_content": None,
            "reply_to_username": None,
            "reply_to_full_name": None
        }

    connection = get_connection()

    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT
                    messages.id,
                    messages.content,
                    users.username,
                    users.full_name
                FROM messages
                JOIN users ON messages.sender_id = users.id
                WHERE messages.id = %s
                  AND messages.conversation_id = %s
                  AND messages.deleted_at IS NULL
                  AND messages.expires_at > NOW()
                LIMIT 1
                """,
                (reply_to_message_id, conversation_id)
            )

            row = cursor.fetchone()

            if row is None:
                return {
                    "reply_to_message_id": reply_to_message_id,
                    "reply_to_content": "پیام حذف شده یا منقضی شده",
                    "reply_to_username": None,
                    "reply_to_full_name": None
                }

            return {
                "reply_to_message_id": row[0],
                "reply_to_content": row[1],
                "reply_to_username": row[2],
                "reply_to_full_name": row[3]
            }

    finally:
        connection.close()


# ذخیره پیام با زمان انقضای ۲۴ ساعته و امکان Reply
def save_message(
    sender_id,
    conversation_id,
    content,
    reply_to_message_id=None,
    client_message_id=None
):
    if not client_message_id:
        raise ValueError("شناسه یکتای پیام الزامی است.")

    connection = get_connection()

    try:
        with connection.cursor() as cursor:

            _lock_conversation_and_require_member(
                cursor,
                conversation_id,
                sender_id
            )

            validate_reply_target(
                cursor,
                conversation_id,
                reply_to_message_id
            )

            try:
                cursor.execute(
                    """
                    INSERT INTO messages
                    (
                        sender_id,
                        conversation_id,
                        content,
                        reply_to_message_id,
                        expires_at,
                        client_message_id
                    )
                    VALUES (
                        %s,
                        %s,
                        %s,
                        %s,
                        DATE_ADD(NOW(), INTERVAL 24 HOUR),
                        %s
                    )
                    """,
                    (
                        sender_id,
                        conversation_id,
                        content,
                        reply_to_message_id,
                        client_message_id
                    )
                )

                connection.commit()

                return cursor.lastrowid, False

            except pymysql.err.IntegrityError as exc:

                connection.rollback()

                if not exc.args or exc.args[0] != 1062:
                    raise

                cursor.execute(
                    """
                    SELECT
                        id,
                        conversation_id,
                        content,
                        reply_to_message_id
                    FROM messages
                    WHERE sender_id = %s
                      AND client_message_id = %s
                    """,
                    (sender_id, client_message_id)
                )

                existing = cursor.fetchone()

                if existing is None:
                    raise

                if (
                    existing[1] != conversation_id
                    or existing[2] != content
                    or existing[3] != reply_to_message_id
                ):
                    raise ValueError(
                        "شناسه پیام قبلاً برای محتوای دیگری استفاده شده است."
                    )

                return existing[0], True

    except Exception:
        connection.rollback()
        raise

    finally:
        connection.close()

def edit_message(message_id, sender_id, conversation_id, new_content):

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                UPDATE messages

                SET
                    content = %s,
                    edited_at = NOW()

                WHERE
                    id = %s
                    AND sender_id = %s
                    AND conversation_id = %s
                    AND deleted_at IS NULL
                    AND expires_at > NOW()
                """,
                (
                    new_content,
                    message_id,
                    sender_id,
                    conversation_id
                )
            )

            affected_rows = cursor.rowcount

        connection.commit()

        return affected_rows > 0

    except Exception:

        connection.rollback()

        raise

    finally:

        connection.close()




# حذف نرم پیام توسط فرستنده اصلی

def delete_message(message_id, sender_id, conversation_id):

    # جدول صف باید پیش از شروع تراکنش اصلی وجود داشته باشد.
    ensure_attachment_cleanup_queue()

    connection = get_connection()

    try:
        with connection.cursor() as cursor:

            # ترتیب قفل: conversation -> message -> dependent rows
            cursor.execute(
                """
                SELECT id
                FROM conversations
                WHERE id = %s
                FOR UPDATE
                """,
                (conversation_id,)
            )

            if cursor.fetchone() is None:
                connection.rollback()
                return False

            cursor.execute(
                """
                SELECT id
                FROM messages
                WHERE id = %s
                  AND sender_id = %s
                  AND conversation_id = %s
                  AND deleted_at IS NULL
                  AND expires_at > NOW()
                FOR UPDATE
                """,
                (message_id, sender_id, conversation_id)
            )

            if cursor.fetchone() is None:
                connection.rollback()
                return False

            # ثبت نام فایل‌ها در صف پیش از حذف metadata
            cursor.execute(
                """
                INSERT IGNORE INTO attachment_cleanup_queue
                    (stored_name)
                SELECT stored_name
                FROM message_attachments
                WHERE message_id = %s
                  AND stored_name <> ''
                """,
                (message_id,)
            )

            # حذف نرم پیام
            cursor.execute(
                """
                UPDATE messages
                SET deleted_at = NOW()
                WHERE id = %s
                  AND sender_id = %s
                  AND conversation_id = %s
                  AND deleted_at IS NULL
                  AND expires_at > NOW()
                """,
                (message_id, sender_id, conversation_id)
            )

            if cursor.rowcount != 1:
                connection.rollback()
                return False

            # حذف داده‌های وابسته در همان تراکنش
            cursor.execute(
                """
                DELETE FROM notifications
                WHERE message_id = %s
                  AND conversation_id = %s
                """,
                (message_id, conversation_id)
            )

            cursor.execute(
                """
                DELETE FROM message_receipts
                WHERE message_id = %s
                """,
                (message_id,)
            )

            cursor.execute(
                """
                DELETE FROM message_reactions
                WHERE message_id = %s
                """,
                (message_id,)
            )

            cursor.execute(
                """
                DELETE FROM message_attachments
                WHERE message_id = %s
                """,
                (message_id,)
            )

        connection.commit()
        return True

    except Exception:
        connection.rollback()
        raise

    finally:
        connection.close()


# دریافت تاریخچه پیام‌های منقضی‌نشده

def get_conversation_messages(
    conversation_id,
    limit=50,
    before_created_at=None,
    before_message_id=None
):
    if (
        not isinstance(limit, int)
        or isinstance(limit, bool)
        or limit < 1
        or limit > 100
    ):
        raise ValueError("Invalid history page limit")

    if (before_created_at is None) != (before_message_id is None):
        raise ValueError("Incomplete history cursor")

    if before_message_id is not None and (
        not isinstance(before_message_id, int)
        or isinstance(before_message_id, bool)
        or before_message_id <= 0
    ):
        raise ValueError("Invalid history cursor message ID")

    connection = get_connection()

    try:
        with connection.cursor() as cursor:

            query = """
                SELECT
                    messages.id,
                    messages.sender_id,
                    messages.conversation_id,
                    messages.content,
                    messages.created_at,
                    messages.expires_at,
                    messages.edited_at,
                    users.username,
                    users.full_name,
                    messages.reply_to_message_id,

                    CASE
                        WHEN messages.reply_to_message_id IS NULL
                            THEN NULL
                        WHEN reply.id IS NULL
                            THEN 'پیام حذف شده یا منقضی شده'
                        ELSE reply.content
                    END AS reply_to_content,

                    CASE
                        WHEN reply.id IS NOT NULL
                            THEN reply_user.username
                        ELSE NULL
                    END AS reply_to_username,

                    CASE
                        WHEN reply.id IS NOT NULL
                            THEN reply_user.full_name
                        ELSE NULL
                    END AS reply_to_full_name,

                    users.profile_image

                FROM messages

                JOIN users
                    ON messages.sender_id = users.id

                LEFT JOIN messages AS reply
                    ON messages.reply_to_message_id = reply.id
                    AND reply.conversation_id = messages.conversation_id
                    AND reply.deleted_at IS NULL
                    AND reply.expires_at > NOW()

                LEFT JOIN users AS reply_user
                    ON reply.sender_id = reply_user.id

                WHERE messages.conversation_id = %s
                  AND messages.expires_at > NOW()
                  AND messages.deleted_at IS NULL
            """

            params = [conversation_id]

            if before_created_at is not None:
                query += """
                  AND (
                      messages.created_at < %s
                      OR (
                          messages.created_at = %s
                          AND messages.id < %s
                      )
                  )
                """

                params.extend([
                    before_created_at,
                    before_created_at,
                    before_message_id
                ])

            query += """
                ORDER BY messages.created_at DESC, messages.id DESC
                LIMIT %s
            """

            params.append(limit + 1)

            cursor.execute(query, tuple(params))
            results = cursor.fetchall()

            has_more = len(results) > limit
            results = results[:limit]

            messages = []

            for row in results:
                messages.append({
                    "id": row[0],
                    "sender_id": row[1],
                    "conversation_id": row[2],
                    "content": row[3],
                    "created_at": row[4],
                    "expires_at": row[5],
                    "edited_at": row[6],
                    "username": row[7],
                    "full_name": row[8],
                    "reply_to_message_id": row[9],
                    "reply_to_content": row[10],
                    "reply_to_username": row[11],
                    "reply_to_full_name": row[12],
                    "profile_image": row[13]
                })

            messages.reverse()

            return messages, has_more

    finally:
        connection.close()



# جست‌وجو در پیام‌های یک گفت‌وگو
def search_conversation_messages(user_id, conversation_id, keyword):

    # بررسی عضویت کاربر در گفت‌وگو
    if not is_conversation_member(user_id, conversation_id):
        return []

    # حذف فاصله‌های اضافی ابتدا و انتهای عبارت
    keyword = keyword.strip()

    # جلوگیری از جست‌وجوی عبارت خالی
    if not keyword:
        return []

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                SELECT
                    messages.id,
                    messages.sender_id,
                    messages.conversation_id,
                    messages.content,
                    messages.created_at,
                    messages.expires_at,
                    messages.edited_at,
                    users.username,
                    users.full_name
                FROM messages
                JOIN users
                    ON messages.sender_id = users.id
                WHERE messages.conversation_id = %s
                  AND messages.content LIKE %s
                  AND messages.expires_at > NOW()
                  AND messages.deleted_at IS NULL
                ORDER BY messages.created_at DESC
                """,
                (
                    conversation_id,
                    f"%{keyword}%"
                )
            )

            results = cursor.fetchall()

            messages = []

            for row in results:

                messages.append({
                    "id": row[0],
                    "sender_id": row[1],
                    "conversation_id": row[2],
                    "content": row[3],
                    "created_at": row[4],
                    "expires_at": row[5],
                    "edited_at": row[6],
                    "username": row[7],
                    "full_name": row[8]
                })

            return messages

    finally:

        connection.close()



# حذف پیام‌های منقضی‌شده
def delete_expired_messages():

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                DELETE FROM messages
                WHERE expires_at <= NOW()
                """
            )

            deleted_count = cursor.rowcount

            connection.commit()

            return deleted_count

    except Exception:

        connection.rollback()

        raise

    finally:

        connection.close()




# ==========================================
# صف مستقل حذف فایل‌های پیوست
# ==========================================

def ensure_attachment_cleanup_queue():

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                CREATE TABLE IF NOT EXISTS attachment_cleanup_queue (
                    id BIGINT NOT NULL AUTO_INCREMENT,
                    stored_name VARCHAR(255) NOT NULL,
                    attempts INT NOT NULL DEFAULT 0,
                    last_error TEXT DEFAULT NULL,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                        ON UPDATE CURRENT_TIMESTAMP,
                    PRIMARY KEY (id),
                    UNIQUE KEY uq_cleanup_stored_name (stored_name)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
                """
            )

        connection.commit()

    except Exception:

        connection.rollback()
        raise

    finally:

        connection.close()


def get_attachment_cleanup_jobs(limit=100):

    ensure_attachment_cleanup_queue()

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                SELECT id, stored_name
                FROM attachment_cleanup_queue
                ORDER BY id ASC
                LIMIT %s
                """,
                (limit,)
            )

            return cursor.fetchall()

    finally:

        connection.close()


def delete_attachment_cleanup_job(job_id):

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                DELETE FROM attachment_cleanup_queue
                WHERE id = %s
                """,
                (job_id,)
            )

        connection.commit()

    except Exception:

        connection.rollback()
        raise

    finally:

        connection.close()


def update_attachment_cleanup_job_error(job_id, error):

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                UPDATE attachment_cleanup_queue
                SET attempts = attempts + 1,
                    last_error = %s
                WHERE id = %s
                """,
                (str(error)[:2000], job_id)
            )

        connection.commit()

    except Exception:

        connection.rollback()
        raise

    finally:

        connection.close()


# حذف پیام‌های منقضی‌شده همراه با ثبت فایل‌ها در صف Cleanup

def delete_expired_messages_with_attachments():

    # ساخت جدول قبل از شروع تراکنش اصلی
    ensure_attachment_cleanup_queue()

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                SELECT DISTINCT a.stored_name
                FROM message_attachments AS a
                INNER JOIN messages AS m
                    ON m.id = a.message_id
                WHERE m.expires_at <= NOW()
                """
            )

            rows = cursor.fetchall()
            stored_names = [row[0] for row in rows]

            # ثبت Jobها قبل از حذف پیام‌ها
            for stored_name in stored_names:

                if not stored_name:
                    continue

                cursor.execute(
                    """
                    INSERT IGNORE INTO attachment_cleanup_queue
                    (stored_name)
                    VALUES (%s)
                    """,
                    (stored_name,)
                )

            cursor.execute(
                """
                DELETE FROM messages
                WHERE expires_at <= NOW()
                """
            )

            deleted_count = cursor.rowcount

        connection.commit()

        return deleted_count, stored_names

    except Exception:

        connection.rollback()
        raise

    finally:

        connection.close()




def get_user_conversations(user_id):

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                SELECT
                    c.id,
                    c.conversation_type,
                    c.title,

                    CASE
                        WHEN c.conversation_type = 'private' THEN (
                            SELECT u.id
                            FROM conversation_members AS other_member
                            JOIN users AS u
                                ON u.id = other_member.user_id
                            WHERE
                                other_member.conversation_id = c.id
                                AND other_member.user_id != %s
                            LIMIT 1
                        )
                        ELSE NULL
                    END AS other_user_id,

                    CASE
                        WHEN c.conversation_type = 'private' THEN (
                            SELECT u.username
                            FROM conversation_members AS other_member
                            JOIN users AS u
                                ON u.id = other_member.user_id
                            WHERE
                                other_member.conversation_id = c.id
                                AND other_member.user_id != %s
                            LIMIT 1
                        )
                        ELSE NULL
                    END AS other_username,

                    CASE
                        WHEN c.conversation_type = 'private' THEN (
                            SELECT u.full_name
                            FROM conversation_members AS other_member
                            JOIN users AS u
                                ON u.id = other_member.user_id
                            WHERE
                                other_member.conversation_id = c.id
                                AND other_member.user_id != %s
                            LIMIT 1
                        )
                        ELSE NULL
                    END AS other_full_name

                FROM conversations AS c

                JOIN conversation_members AS current_member
                    ON c.id = current_member.conversation_id

                WHERE current_member.user_id = %s

                ORDER BY c.created_at DESC
                """,
                (user_id, user_id, user_id, user_id)
            )

            results = cursor.fetchall()

            return [
                {
                    "conversation_id": row[0],
                    "conversation_type": row[1],
                    "title": row[2],
                    "other_user_id": row[3],
                    "other_username": row[4],
                    "other_full_name": row[5]
                }
                for row in results
            ]

    finally:

        connection.close()



def mark_message_delivered(message_id, user_id):

    connection = get_connection()

    try:
        with connection.cursor() as cursor:

            cursor.execute(
                """
                SELECT conversation_id
                FROM messages
                WHERE id = %s
                  AND sender_id != %s
                  AND deleted_at IS NULL
                  AND expires_at > NOW()
                """,
                (message_id, user_id)
            )

            row = cursor.fetchone()

            if row is None:
                connection.rollback()
                return False

            conversation_id = row[0]

            _lock_conversation_and_require_member(
                cursor, conversation_id, user_id
            )

            # قفل مجدد و اعتبارسنجی پیام پس از قفل گفت‌وگو و عضویت
            cursor.execute(
                """
                SELECT id
                FROM messages
                WHERE id = %s
                  AND conversation_id = %s
                  AND sender_id != %s
                  AND deleted_at IS NULL
                  AND expires_at > NOW()
                FOR UPDATE
                """,
                (message_id, conversation_id, user_id)
            )

            if cursor.fetchone() is None:
                connection.rollback()
                return False

            cursor.execute(
                """
                INSERT INTO message_receipts
                    (message_id, user_id, delivered_at)
                VALUES (%s, %s, NOW())
                ON DUPLICATE KEY UPDATE
                    delivered_at = COALESCE(delivered_at, NOW())
                """,
                (message_id, user_id)
            )

            saved = cursor.rowcount > 0

        connection.commit()
        return saved

    except ConversationMembershipError:
        connection.rollback()
        return False

    except Exception:
        connection.rollback()
        raise

    finally:
        connection.close()





def mark_message_read(message_id, user_id):

    connection = get_connection()

    try:
        with connection.cursor() as cursor:

            cursor.execute(
                """
                SELECT conversation_id
                FROM messages
                WHERE id = %s
                  AND sender_id != %s
                  AND deleted_at IS NULL
                  AND expires_at > NOW()
                """,
                (message_id, user_id)
            )

            row = cursor.fetchone()

            if row is None:
                connection.rollback()
                return False

            conversation_id = row[0]

            _lock_conversation_and_require_member(
                cursor, conversation_id, user_id
            )

            cursor.execute(
                """
                SELECT id
                FROM messages
                WHERE id = %s
                  AND conversation_id = %s
                  AND sender_id != %s
                  AND deleted_at IS NULL
                  AND expires_at > NOW()
                FOR UPDATE
                """,
                (message_id, conversation_id, user_id)
            )

            if cursor.fetchone() is None:
                connection.rollback()
                return False

            cursor.execute(
                """
                INSERT INTO message_receipts
                    (message_id, user_id, delivered_at, read_at)
                VALUES (%s, %s, NOW(), NOW())
                ON DUPLICATE KEY UPDATE
                    delivered_at = COALESCE(delivered_at, NOW()),
                    read_at = COALESCE(read_at, NOW())
                """,
                (message_id, user_id)
            )

            saved = cursor.rowcount > 0

        connection.commit()
        return saved

    except ConversationMembershipError:
        connection.rollback()
        return False

    except Exception:
        connection.rollback()
        raise

    finally:
        connection.close()





def get_message_sender_info(message_id):

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                SELECT
                    m.sender_id,
                    u.username,
                    m.conversation_id,
                    m.expires_at,
                    m.deleted_at

                FROM messages AS m

                JOIN users AS u
                    ON m.sender_id = u.id

                WHERE m.id = %s
                """,
                (message_id,)
            )

            result = cursor.fetchone()

            if result is None:
                return None

            return {
                "sender_id": result[0],
                "username": result[1],
                "conversation_id": result[2],
                "expires_at": result[3],
                "deleted_at": result[4]
            }

    finally:

        connection.close()




# دریافت وضعیت رسیدهای پیام‌های ارسالی کاربر
def get_message_receipts(message_ids, receiver_id):

    if not message_ids:
        return {}

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            placeholders = ",".join(
                ["%s"] * len(message_ids)
            )

            cursor.execute(
                f"""
                SELECT
                    message_id,
                    delivered_at,
                    read_at

                FROM message_receipts

                WHERE
                    user_id = %s
                    AND message_id IN ({placeholders})
                """,
                [receiver_id] + list(message_ids)
            )

            results = cursor.fetchall()

            receipts = {}

            for row in results:

                receipts[row[0]] = {
                    "delivered_at": row[1],
                    "read_at": row[2]
                }

            return receipts

    finally:

        connection.close()

# ثبت اطلاعات پیوست در پایگاه داده
def save_message_attachment(
    message_id,
    original_name,
    stored_name,
    mime_type,
    file_size
):

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                INSERT INTO message_attachments
                (
                    message_id,
                    original_name,
                    stored_name,
                    mime_type,
                    file_size
                )
                VALUES (%s, %s, %s, %s, %s)
                """,
                (
                    message_id,
                    original_name,
                    stored_name,
                    mime_type,
                    file_size
                )
            )

            attachment_id = cursor.lastrowid

        connection.commit()

        return attachment_id

    except Exception:

        connection.rollback()

        raise

    finally:

        connection.close()



# دریافت پیوست‌های یک پیام
def get_message_attachments(message_id):

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                SELECT
                    id,
                    message_id,
                    original_name,
                    stored_name,
                    mime_type,
                    file_size,
                    created_at
                FROM message_attachments
                WHERE message_id = %s
                ORDER BY id ASC
                """,
                (message_id,)
            )

            results = cursor.fetchall()

            attachments = []

            for row in results:

                attachments.append({
                    "id": row[0],
                    "message_id": row[1],
                    "original_name": row[2],
                    "stored_name": row[3],
                    "mime_type": row[4],
                    "file_size": row[5],
                    "created_at": row[6]
                })

            return attachments

    finally:

        connection.close()


# دریافت گروهی پیوست‌های چند پیام
def get_attachments_for_messages(message_ids):

    if not message_ids:
        return {}

    connection = get_connection()

    try:

        placeholders = ", ".join(
            ["%s"] * len(message_ids)
        )

        with connection.cursor() as cursor:

            cursor.execute(
                f"""
                SELECT
                    id,
                    message_id,
                    original_name,
                    stored_name,
                    mime_type,
                    file_size,
                    created_at
                FROM message_attachments
                WHERE message_id IN ({placeholders})
                ORDER BY id ASC
                """,
                tuple(message_ids)
            )

            results = cursor.fetchall()

            attachments_by_message = {}

            for row in results:

                message_id = row[1]

                if message_id not in attachments_by_message:
                    attachments_by_message[message_id] = []

                attachments_by_message[message_id].append({

                    "id": row[0],
                    "message_id": row[1],
                    "original_name": row[2],
                    "stored_name": row[3],
                    "mime_type": row[4],
                    "file_size": row[5],
                    "created_at": row[6]

                })

            return attachments_by_message

    finally:

        connection.close()



# ثبت پیام و اطلاعات پیوست در یک تراکنش

# ثبت پیام و اطلاعات پیوست در یک تراکنش با امکان Reply
def save_message_with_attachment(
    sender_id,
    conversation_id,
    content,
    original_name,
    stored_name,
    mime_type,
    file_size,
    reply_to_message_id=None
):

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            _lock_conversation_and_require_member(
                cursor,
                conversation_id,
                sender_id
            )

            validate_reply_target(
                cursor,
                conversation_id,
                reply_to_message_id
            )

            # ثبت پیام
            cursor.execute(
                """
                INSERT INTO messages
                (
                    sender_id,
                    conversation_id,
                    content,
                    reply_to_message_id,
                    expires_at
                )
                VALUES (
                    %s,
                    %s,
                    %s,
                    %s,
                    DATE_ADD(NOW(), INTERVAL 24 HOUR)
                )
                """,
                (
                    sender_id,
                    conversation_id,
                    content,
                    reply_to_message_id
                )
            )

            message_id = cursor.lastrowid

            # ثبت اطلاعات فایل
            cursor.execute(
                """
                INSERT INTO message_attachments
                (
                    message_id,
                    original_name,
                    stored_name,
                    mime_type,
                    file_size
                )
                VALUES (%s, %s, %s, %s, %s)
                """,
                (
                    message_id,
                    original_name,
                    stored_name,
                    mime_type,
                    file_size
                )
            )

            attachment_id = cursor.lastrowid

        connection.commit()

        return {
            "message_id": message_id,
            "attachment_id": attachment_id
        }

    except Exception:

        connection.rollback()

        raise

    finally:

        connection.close()


# دریافت اطلاعات پیوست برای دانلود امن
# ==========================================

def get_attachment_for_download(attachment_id):

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                SELECT
                    a.id,
                    a.original_name,
                    a.stored_name,
                    a.mime_type,
                    a.file_size,
                    m.conversation_id,
                    (
                        m.deleted_at IS NULL
                        AND (
                            m.expires_at IS NULL
                            OR m.expires_at > NOW()
                        )
                    ) AS is_available

                FROM message_attachments AS a

                INNER JOIN messages AS m
                    ON a.message_id = m.id

                WHERE a.id = %s

                LIMIT 1
                """,
                (attachment_id,)
            )

            row = cursor.fetchone()

            if row is None:
                return None

            return {
                "id": row[0],
                "original_name": row[1],
                "stored_name": row[2],
                "mime_type": row[3],
                "file_size": row[4],
                "conversation_id": row[5],
                "is_available": bool(row[6])
            }

    finally:
        connection.close()




# ==========================================
# امکانات گفت‌وگوی گروهی
# ==========================================

def get_conversation_info(conversation_id):

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                SELECT id, conversation_type, title
                FROM conversations
                WHERE id = %s
                """,
                (conversation_id,)
            )

            row = cursor.fetchone()

            if row is None:
                return None

            return {
                "conversation_id": row[0],
                "conversation_type": row[1],
                "title": row[2]
            }

    finally:

        connection.close()


def _validate_group_title_for_db(value):
    """Validate and normalize group titles at the database boundary."""
    if not isinstance(value, str):
        raise ValueError("نام گروه باید متن معتبر باشد.")

    if any(
        ord(char) < 32
        or 127 <= ord(char) <= 159
        or ord(char) in (0x2028, 0x2029)
        for char in value
    ):
        raise ValueError("نام گروه نباید شامل کاراکترهای کنترلی یا خط جدید باشد.")

    title = value.strip()

    if not title:
        raise ValueError("نام گروه الزامی است.")

    if len(title) > 100:
        raise ValueError("نام گروه حداکثر ۱۰۰ کاراکتر باشد.")

    return title


def create_group_conversation(creator_id, title, member_ids):
    title = _validate_group_title_for_db(title)
    member_ids = list(dict.fromkeys([creator_id] + list(member_ids)))
    connection = get_connection()

    try:
        with connection.cursor() as cursor:
            placeholders = ",".join(["%s"] * len(member_ids))
            cursor.execute(
                f"SELECT id FROM users WHERE id IN ({placeholders})",
                tuple(member_ids)
            )
            existing_ids = {row[0] for row in cursor.fetchall()}

            if existing_ids != set(member_ids):
                raise ValueError("یک یا چند کاربر در دیتابیس وجود ندارند.")

            cursor.execute(
                """
                INSERT INTO conversations (
                    conversation_type, title, owner_user_id
                )
                VALUES ('group', %s, %s)
                """,
                (title, creator_id)
            )
            conversation_id = cursor.lastrowid

            cursor.executemany(
                """
                INSERT INTO conversation_members (conversation_id, user_id)
                VALUES (%s, %s)
                """,
                [(conversation_id, member_id) for member_id in member_ids]
            )

        connection.commit()
        return conversation_id

    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()


def add_group_members(conversation_id, actor_id, member_ids):
    member_ids = list(dict.fromkeys(member_ids))
    connection = get_connection()

    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT conversation_type, owner_user_id
                FROM conversations
                WHERE id = %s
                FOR UPDATE
                """,
                (conversation_id,)
            )
            conversation = cursor.fetchone()

            if conversation is None or conversation[0] != "group":
                return False
            if conversation[1] != actor_id:
                return False
            if not member_ids:
                connection.commit()
                return True

            placeholders = ",".join(["%s"] * len(member_ids))
            cursor.execute(
                f"SELECT id FROM users WHERE id IN ({placeholders})",
                tuple(member_ids)
            )
            existing_ids = {row[0] for row in cursor.fetchall()}

            if existing_ids != set(member_ids):
                raise ValueError("یک یا چند کاربر در دیتابیس وجود ندارند.")

            cursor.execute(
                """
                SELECT user_id
                FROM conversation_members
                WHERE conversation_id = %s
                """,
                (conversation_id,)
            )
            current_members = {row[0] for row in cursor.fetchall()}

            new_members = [
                member_id for member_id in member_ids
                if member_id not in current_members
            ]

            if new_members:
                cursor.executemany(
                    """
                    INSERT INTO conversation_members (conversation_id, user_id)
                    VALUES (%s, %s)
                    """,
                    [(conversation_id, member_id) for member_id in new_members]
                )

        connection.commit()
        return True

    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()



# ==========================================
# امکانات مدیریت اعلان‌ها
# ==========================================

# ایجاد اعلان برای یک کاربر

def create_notification(
    recipient_id,
    sender_id,
    conversation_id,
    message_id,
    notification_type,
    message_preview
):

    allowed_types = {
        "private_message",
        "group_message",
        "attachment",
        "voice_message"
    }

    if notification_type not in allowed_types:
        raise ValueError("Invalid notification type.")

    message_preview = str(message_preview)[:255]

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            # قفل گفت‌وگو برای هماهنگی با حذف پیام و تغییر عضویت
            cursor.execute(
                """
                SELECT id
                FROM conversations
                WHERE id = %s
                FOR UPDATE
                """,
                (conversation_id,)
            )

            if cursor.fetchone() is None:
                connection.commit()
                return None

            # بررسی عضویت گیرنده
            cursor.execute(
                """
                SELECT 1
                FROM conversation_members
                WHERE conversation_id = %s
                  AND user_id = %s
                LIMIT 1
                FOR UPDATE
                """,
                (conversation_id, recipient_id)
            )

            if cursor.fetchone() is None:
                connection.commit()
                return None

            # قفل پیام و جلوگیری از اعلان برای پیام حذف‌شده یا منقضی
            cursor.execute(
                """
                SELECT id
                FROM messages
                WHERE id = %s
                  AND conversation_id = %s
                  AND deleted_at IS NULL
                  AND expires_at > NOW()
                FOR UPDATE
                """,
                (message_id, conversation_id)
            )

            if cursor.fetchone() is None:
                connection.commit()
                return None

            # ایجاد اعلان با جلوگیری از رکورد تکراری
            cursor.execute(
                """
                INSERT INTO notifications (
                    recipient_id,
                    sender_id,
                    conversation_id,
                    message_id,
                    notification_type,
                    message_preview
                )
                VALUES (%s, %s, %s, %s, %s, %s)

                ON DUPLICATE KEY UPDATE
                    id = LAST_INSERT_ID(id)
                """,
                (
                    recipient_id,
                    sender_id,
                    conversation_id,
                    message_id,
                    notification_type,
                    message_preview
                )
            )

            notification_id = cursor.lastrowid

        connection.commit()

        return notification_id

    except Exception:

        connection.rollback()
        raise

    finally:

        connection.close()


# دریافت اعلان‌های یک کاربر


def get_user_notifications(
    user_id,
    limit=50,
    offset=0,
    unread_only=False
):

    limit = max(1, min(int(limit), 100))
    offset = max(0, int(offset))

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            query = """
                SELECT
                    n.id,
                    n.recipient_id,
                    n.sender_id,
                    n.conversation_id,
                    n.message_id,
                    n.notification_type,
                    n.message_preview,
                    n.created_at,
                    n.read_at,
                    s.username,
                    s.full_name,
                    c.conversation_type,
                    c.title

                FROM notifications n

                LEFT JOIN users s
                    ON s.id = n.sender_id

                INNER JOIN conversations c
                    ON c.id = n.conversation_id

                WHERE n.recipient_id = %s

                  AND (
                      c.conversation_type <> 'group'
                      OR EXISTS (
                          SELECT 1
                          FROM conversation_members cm
                          WHERE cm.conversation_id = n.conversation_id
                            AND cm.user_id = n.recipient_id
                      )
                  )
            """

            params = [user_id]

            if unread_only:
                query += " AND n.read_at IS NULL"

            query += """
                ORDER BY n.created_at DESC, n.id DESC
                LIMIT %s OFFSET %s
            """

            params.extend([limit, offset])

            cursor.execute(query, tuple(params))

            rows = cursor.fetchall()

            notifications = []

            for row in rows:

                notifications.append({
                    "id": row[0],
                    "recipient_id": row[1],
                    "sender_id": row[2],
                    "conversation_id": row[3],
                    "message_id": row[4],
                    "notification_type": row[5],
                    "message_preview": row[6],
                    "created_at": row[7],
                    "read_at": row[8],
                    "sender_username": row[9],
                    "sender_full_name": row[10],
                    "conversation_type": row[11],
                    "conversation_title": row[12],
                    "is_read": row[8] is not None
                })

            return notifications

    finally:

        connection.close()



def get_unread_private_message_counts(user_id):
    """Count unread private notifications grouped by sender."""

    connection = get_connection()

    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT n.sender_id, COUNT(*)
                FROM notifications n
                INNER JOIN conversations c
                    ON c.id = n.conversation_id
                WHERE n.recipient_id = %s
                  AND n.read_at IS NULL
                  AND c.conversation_type = 'private'
                  AND n.sender_id IS NOT NULL
                GROUP BY n.sender_id
                """,
                (user_id,)
            )

            return {
                int(row[0]): int(row[1])
                for row in cursor.fetchall()
            }

    finally:
        connection.close()


def get_unread_notification_count(user_id):

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                SELECT COUNT(*)
                FROM notifications n
                INNER JOIN conversations c
                    ON c.id = n.conversation_id
                WHERE n.recipient_id = %s
                  AND n.read_at IS NULL

                  AND (
                      c.conversation_type <> 'group'
                      OR EXISTS (
                          SELECT 1
                          FROM conversation_members cm
                          WHERE cm.conversation_id = n.conversation_id
                            AND cm.user_id = n.recipient_id
                      )
                  )
                """,
                (user_id,)
            )

            row = cursor.fetchone()

            return row[0]

    finally:

        connection.close()


def mark_notification_read(notification_id, user_id):

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                UPDATE notifications
                SET read_at = CURRENT_TIMESTAMP
                WHERE id = %s
                  AND recipient_id = %s
                  AND read_at IS NULL
                """,
                (notification_id, user_id)
            )

            affected_rows = cursor.rowcount

        connection.commit()

        return affected_rows > 0

    except Exception:

        connection.rollback()
        raise

    finally:

        connection.close()


# خوانده‌شده کردن تمام اعلان‌های یک کاربر

def mark_all_notifications_read(user_id):

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                UPDATE notifications
                SET read_at = CURRENT_TIMESTAMP
                WHERE recipient_id = %s
                  AND read_at IS NULL
                """,
                (user_id,)
            )

            affected_rows = cursor.rowcount

        connection.commit()

        return affected_rows

    except Exception:

        connection.rollback()
        raise

    finally:

        connection.close()


# خوانده‌شده کردن اعلان مربوط به یک پیام مشخص

def mark_notifications_read_by_message(message_id, user_id):

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                UPDATE notifications
                SET read_at = CURRENT_TIMESTAMP
                WHERE message_id = %s
                  AND recipient_id = %s
                  AND read_at IS NULL
                """,
                (message_id, user_id)
            )

            affected_rows = cursor.rowcount

        connection.commit()

        return affected_rows

    except Exception:

        connection.rollback()
        raise

    finally:

        connection.close()


# ==========================================
# 28.2 - Message Reactions
# ==========================================

# واکنش‌های مجاز پیام‌ها
ALLOWED_MESSAGE_REACTIONS = {
    "👍",
    "❤️",
    "😂",
    "😮",
    "😢",
    "🙏"
}


# دریافت واکنش‌های یک یا چند پیام
def get_message_reactions(message_ids):

    if not isinstance(message_ids, (list, tuple, set)):
        raise ValueError("فهرست شناسه پیام‌ها معتبر نیست.")

    valid_ids = list(dict.fromkeys(message_ids))

    if not valid_ids:
        return {}

    for message_id in valid_ids:
        if (
            not isinstance(message_id, int)
            or isinstance(message_id, bool)
            or message_id <= 0
        ):
            raise ValueError("شناسه پیام معتبر نیست.")

    connection = get_connection()

    try:
        with connection.cursor() as cursor:

            placeholders = ", ".join(
                ["%s"] * len(valid_ids)
            )

            cursor.execute(
                f"""
                SELECT
                    mr.message_id,
                    mr.user_id,
                    mr.reaction,
                    mr.created_at,
                    users.username,
                    users.full_name
                FROM message_reactions AS mr

                JOIN users
                    ON users.id = mr.user_id

                JOIN messages
                    ON messages.id = mr.message_id

                WHERE mr.message_id IN ({placeholders})
                  AND messages.deleted_at IS NULL
                  AND messages.expires_at > NOW()

                ORDER BY mr.created_at ASC
                """,
                tuple(valid_ids)
            )

            results = cursor.fetchall()

            reactions_by_message = {
                message_id: []
                for message_id in valid_ids
            }

            for row in results:

                reactions_by_message[row[0]].append({
                    "user_id": row[1],
                    "reaction": row[2],
                    "created_at": (
                        row[3].isoformat()
                        if row[3]
                        else None
                    ),
                    "username": row[4],
                    "full_name": row[5]
                })

            return reactions_by_message

    finally:
        connection.close()


# ثبت، جایگزینی یا لغو واکنش کاربر
def set_message_reaction(message_id, user_id, reaction):

    if (
        not isinstance(message_id, int)
        or isinstance(message_id, bool)
        or message_id <= 0
    ):
        raise ValueError("شناسه پیام معتبر نیست.")

    if (
        not isinstance(user_id, int)
        or isinstance(user_id, bool)
        or user_id <= 0
    ):
        raise ValueError("شناسه کاربر معتبر نیست.")

    if (
        not isinstance(reaction, str)
        or reaction not in ALLOWED_MESSAGE_REACTIONS
    ):
        raise ValueError("نوع واکنش مجاز نیست.")

    connection = get_connection()

    try:
        with connection.cursor() as cursor:

            cursor.execute(
                """
                SELECT conversation_id
                FROM messages
                WHERE id = %s
                  AND deleted_at IS NULL
                  AND expires_at > NOW()
                """,
                (message_id,)
            )

            row = cursor.fetchone()

            if row is None:
                raise ValueError(
                    "پیام پیدا نشد یا منقضی شده است."
                )

            conversation_id = row[0]

            _lock_conversation_and_require_member(
                cursor, conversation_id, user_id
            )

            cursor.execute(
                """
                SELECT id
                FROM messages
                WHERE id = %s
                  AND conversation_id = %s
                  AND deleted_at IS NULL
                  AND expires_at > NOW()
                FOR UPDATE
                """,
                (message_id, conversation_id)
            )

            if cursor.fetchone() is None:
                raise ValueError(
                    "پیام پیدا نشد یا منقضی شده است."
                )

            cursor.execute(
                """
                SELECT reaction
                FROM message_reactions
                WHERE message_id = %s
                  AND user_id = %s
                FOR UPDATE
                """,
                (message_id, user_id)
            )

            existing = cursor.fetchone()

            if existing is not None and existing[0] == reaction:

                cursor.execute(
                    """
                    DELETE FROM message_reactions
                    WHERE message_id = %s
                      AND user_id = %s
                    """,
                    (message_id, user_id)
                )

                action = "removed"

            else:

                cursor.execute(
                    """
                    INSERT INTO message_reactions
                        (message_id, user_id, reaction)
                    VALUES (%s, %s, %s)
                    ON DUPLICATE KEY UPDATE
                        reaction = VALUES(reaction),
                        created_at = CURRENT_TIMESTAMP
                    """,
                    (message_id, user_id, reaction)
                )

                action = "changed" if existing is not None else "added"

        connection.commit()

        return {
            "conversation_id": conversation_id,
            "action": action,
            "message_id": message_id,
            "reaction": None if action == "removed" else reaction,
            "reactions": get_message_reactions([message_id])[message_id]
        }

    except Exception:
        connection.rollback()
        raise

    finally:
        connection.close()





# حذف واکنش کاربر از یک پیام
def remove_message_reaction(message_id, user_id):

    if (
        not isinstance(message_id, int)
        or isinstance(message_id, bool)
        or message_id <= 0
    ):
        raise ValueError("شناسه پیام معتبر نیست.")

    if (
        not isinstance(user_id, int)
        or isinstance(user_id, bool)
        or user_id <= 0
    ):
        raise ValueError("شناسه کاربر معتبر نیست.")

    connection = get_connection()

    try:
        with connection.cursor() as cursor:

            cursor.execute(
                """
                SELECT conversation_id
                FROM messages
                WHERE id = %s
                  AND deleted_at IS NULL
                  AND expires_at > NOW()
                """,
                (message_id,)
            )

            row = cursor.fetchone()

            if row is None:
                raise ValueError(
                    "پیام پیدا نشد یا منقضی شده است."
                )

            conversation_id = row[0]

            _lock_conversation_and_require_member(
                cursor, conversation_id, user_id
            )

            cursor.execute(
                """
                SELECT id
                FROM messages
                WHERE id = %s
                  AND conversation_id = %s
                  AND deleted_at IS NULL
                  AND expires_at > NOW()
                FOR UPDATE
                """,
                (message_id, conversation_id)
            )

            if cursor.fetchone() is None:
                raise ValueError(
                    "پیام پیدا نشد یا منقضی شده است."
                )

            cursor.execute(
                """
                DELETE FROM message_reactions
                WHERE message_id = %s
                  AND user_id = %s
                """,
                (message_id, user_id)
            )

            removed = cursor.rowcount > 0

        connection.commit()

        return {
            "conversation_id": conversation_id,
            "removed": removed,
            "message_id": message_id,
            "reactions": get_message_reactions([message_id])[message_id]
        }

    except Exception:
        connection.rollback()
        raise

    finally:
        connection.close()





# دریافت نام فایل تصویر پروفایل کاربر
def get_user_profile_image(user_id):

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                SELECT profile_image
                FROM users
                WHERE id = %s
                """,
                (user_id,)
            )

            result = cursor.fetchone()

            return result[0] if result else None

    finally:

        connection.close()


# به‌روزرسانی تصویر پروفایل کاربر
def update_user_profile_image(user_id, profile_image):

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                UPDATE users
                SET profile_image = %s
                WHERE id = %s
                """,
                (profile_image, user_id)
            )

            connection.commit()

            return cursor.rowcount == 1

    except Exception:

        connection.rollback()

        raise

    finally:

        connection.close()



# STAGE 33.8 GROUP MANAGEMENT FUNCTIONS

def get_group_details(conversation_id):
    connection = get_connection()

    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT id, conversation_type, title, owner_user_id
                FROM conversations
                WHERE id = %s
                """,
                (conversation_id,)
            )
            row = cursor.fetchone()

            if row is None:
                return None

            return {
                "conversation_id": row[0],
                "conversation_type": row[1],
                "title": row[2],
                "creator_id": row[3],
                "owner_user_id": row[3]
            }
    finally:
        connection.close()


def get_user_groups(user_id):
    connection = get_connection()

    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT
                    c.id,
                    c.title,
                    c.created_at,
                    c.owner_user_id,
                    COUNT(all_members.user_id) AS member_count
                FROM conversations c
                JOIN conversation_members mine
                    ON mine.conversation_id = c.id
                   AND mine.user_id = %s
                LEFT JOIN conversation_members all_members
                    ON all_members.conversation_id = c.id
                WHERE c.conversation_type = 'group'
                GROUP BY c.id, c.title, c.created_at, c.owner_user_id
                ORDER BY c.id DESC
                """,
                (user_id,)
            )

            return [
                {
                    "conversation_id": row[0],
                    "title": row[1],
                    "created_at": row[2].isoformat() if row[2] else None,
                    "creator_id": row[3],
                    "owner_user_id": row[3],
                    "member_count": row[4],
                    "is_creator": row[3] == user_id
                }
                for row in cursor.fetchall()
            ]
    finally:
        connection.close()


def rename_group(conversation_id, actor_id, title):
    title = _validate_group_title_for_db(title)
    connection = get_connection()

    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT conversation_type, owner_user_id
                FROM conversations
                WHERE id = %s
                FOR UPDATE
                """,
                (conversation_id,)
            )
            conversation = cursor.fetchone()

            if conversation is None or conversation[0] != "group":
                return "not_found"
            if conversation[1] is None:
                return "not_found"
            if conversation[1] != actor_id:
                return "forbidden"

            cursor.execute(
                """
                UPDATE conversations
                SET title = %s
                WHERE id = %s AND conversation_type = 'group'
                """,
                (title, conversation_id)
            )

        connection.commit()
        return "updated"
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()


def remove_group_member(conversation_id, actor_id, target_user_id):
    connection = get_connection()

    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT conversation_type, owner_user_id
                FROM conversations
                WHERE id = %s
                FOR UPDATE
                """,
                (conversation_id,)
            )
            conversation = cursor.fetchone()

            if conversation is None or conversation[0] != "group":
                return "not_found"

            owner_id = conversation[1]

            if owner_id is None:
                return "not_found"

            if owner_id != actor_id:
                return "forbidden"

            if target_user_id == owner_id:
                return "owner_protected"

            cursor.execute(
                """
                DELETE FROM conversation_members
                WHERE conversation_id = %s
                  AND user_id = %s
                """,
                (conversation_id, target_user_id)
            )

            if cursor.rowcount == 0:
                return "member_not_found"

            # حذف اعلان‌های قبلی عضو حذف‌شده
            # در همان تراکنش حذف عضویت
            cursor.execute(
                """
                DELETE FROM notifications
                WHERE conversation_id = %s
                  AND recipient_id = %s
                """,
                (conversation_id, target_user_id)
            )

        connection.commit()
        return "removed"

    except Exception:
        connection.rollback()
        raise

    finally:
        connection.close()


def leave_group(conversation_id, user_id):
    connection = get_connection()

    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT conversation_type, owner_user_id
                FROM conversations
                WHERE id = %s
                FOR UPDATE
                """,
                (conversation_id,)
            )
            conversation = cursor.fetchone()

            if conversation is None or conversation[0] != "group":
                return "not_found"

            owner_id = conversation[1]

            if owner_id is None:
                return "not_found"

            if owner_id == user_id:
                return "owner_protected"

            cursor.execute(
                """
                DELETE FROM conversation_members
                WHERE conversation_id = %s
                  AND user_id = %s
                """,
                (conversation_id, user_id)
            )

            if cursor.rowcount == 0:
                return "not_member"

            # حذف اعلان‌های قبلی عضو خارج‌شده
            # در همان تراکنش حذف عضویت
            cursor.execute(
                """
                DELETE FROM notifications
                WHERE conversation_id = %s
                  AND recipient_id = %s
                """,
                (conversation_id, user_id)
            )

        connection.commit()
        return "left"

    except Exception:
        connection.rollback()
        raise

    finally:
        connection.close()


def transfer_group_ownership(conversation_id, actor_id, target_user_id):
    connection = get_connection()

    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT conversation_type, owner_user_id
                FROM conversations
                WHERE id = %s
                FOR UPDATE
                """,
                (conversation_id,)
            )
            conversation = cursor.fetchone()

            if conversation is None or conversation[0] != "group":
                return "not_found"

            current_owner_id = conversation[1]
            if current_owner_id is None:
                return "not_found"
            if current_owner_id != actor_id:
                return "forbidden"
            if target_user_id == actor_id:
                return "same_owner"

            cursor.execute(
                """
                SELECT 1
                FROM conversation_members
                WHERE conversation_id = %s AND user_id = %s
                FOR UPDATE
                """,
                (conversation_id, target_user_id)
            )
            if cursor.fetchone() is None:
                return "member_not_found"

            cursor.execute(
                """
                UPDATE conversations
                SET owner_user_id = %s
                WHERE id = %s
                  AND conversation_type = 'group'
                  AND owner_user_id = %s
                """,
                (target_user_id, conversation_id, actor_id)
            )

            if cursor.rowcount != 1:
                raise RuntimeError("تغییر مالکیت گروه انجام نشد.")

        connection.commit()
        return "transferred"

    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()


class RegistrationRequestConflict(ValueError):
    """Raised when a username cannot be requested."""


def create_registration_request(username, password_hash, full_name):

    username = username.strip()
    full_name = full_name.strip()

    if not username or not full_name:
        raise ValueError("نام کاربری و نام کامل الزامی هستند.")

    if username.casefold() == "admin":
        raise RegistrationRequestConflict(
            "این نام کاربری قابل انتخاب نیست."
        )

    connection = get_connection()

    try:
        with connection.cursor() as cursor:

            cursor.execute(
                "SELECT id FROM users WHERE username = %s",
                (username,)
            )

            if cursor.fetchone():
                raise RegistrationRequestConflict(
                    "این نام کاربری قبلاً ثبت شده است."
                )

            cursor.execute(
                """
                SELECT id
                FROM registration_requests
                WHERE pending_username = %s
                """,
                (username,)
            )

            if cursor.fetchone():
                raise RegistrationRequestConflict(
                    "درخواستی با این نام کاربری در انتظار بررسی است."
                )

            cursor.execute(
                """
                INSERT INTO registration_requests
                    (username, password_hash, full_name)
                VALUES (%s, %s, %s)
                """,
                (username, password_hash, full_name)
            )

            request_id = cursor.lastrowid
            connection.commit()
            return request_id

    except pymysql.err.IntegrityError as error:
        connection.rollback()
        raise RegistrationRequestConflict(
            "این نام کاربری قبلاً درخواست شده یا ثبت شده است."
        ) from error

    except Exception:
        connection.rollback()
        raise

    finally:
        connection.close()


# تعداد درخواست‌های عضویت در انتظار بررسی
def get_pending_registration_count():

    connection = get_connection()

    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT COUNT(*)
                FROM registration_requests
                WHERE status = 'pending'
                """
            )

            return cursor.fetchone()[0]

    finally:
        connection.close()


# دریافت فهرست درخواست‌های عضویت در انتظار بررسی
def get_pending_registration_requests():

    connection = get_connection()

    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT id, username, full_name, requested_at
                FROM registration_requests
                WHERE status = 'pending'
                ORDER BY requested_at ASC, id ASC
                """
            )

            rows = cursor.fetchall()

            return [
                {
                    "id": row[0],
                    "username": row[1],
                    "full_name": row[2],
                    "requested_at": row[3]
                }
                for row in rows
            ]

    finally:
        connection.close()


# تأیید درخواست عضویت و ایجاد حساب در یک تراکنش
def approve_registration_request(request_id, reviewer_id):

    connection = get_connection()

    try:
        with connection.cursor() as cursor:

            cursor.execute(
                """
                SELECT username, password_hash, full_name, status
                FROM registration_requests
                WHERE id = %s
                FOR UPDATE
                """,
                (request_id,)
            )

            request_row = cursor.fetchone()

            if request_row is None:
                raise ValueError("درخواست عضویت پیدا نشد.")

            username, password_hash, full_name, status = request_row

            if status != "pending":
                raise ValueError("این درخواست قبلاً بررسی شده است.")

            cursor.execute(
                """
                SELECT id
                FROM users
                WHERE username = %s
                """,
                (username,)
            )

            if cursor.fetchone():
                raise ValueError("این نام کاربری قبلاً ثبت شده است.")

            cursor.execute(
                """
                INSERT INTO users
                    (username, password_hash, full_name, role, account_status)
                VALUES (%s, %s, %s, 'user', 'active')
                """,
                (username, password_hash, full_name)
            )

            user_id = cursor.lastrowid

            cursor.execute(
                """
                UPDATE registration_requests
                SET
                    status = 'approved',
                    reviewed_at = NOW(),
                    reviewed_by = %s
                WHERE id = %s
                  AND status = 'pending'
                """,
                (reviewer_id, request_id)
            )

            if cursor.rowcount != 1:
                raise ValueError("تغییر وضعیت درخواست انجام نشد.")

            connection.commit()

            return user_id

    except Exception:
        connection.rollback()
        raise

    finally:
        connection.close()


# رد درخواست عضویت
def reject_registration_request(request_id, reviewer_id, rejection_reason=None):

    connection = get_connection()

    try:
        with connection.cursor() as cursor:

            cursor.execute(
                """
                SELECT status
                FROM registration_requests
                WHERE id = %s
                FOR UPDATE
                """,
                (request_id,)
            )

            request_row = cursor.fetchone()

            if request_row is None:
                raise ValueError("درخواست عضویت پیدا نشد.")

            if request_row[0] != "pending":
                raise ValueError("این درخواست قبلاً بررسی شده است.")

            cursor.execute(
                """
                UPDATE registration_requests
                SET
                    status = 'rejected',
                    reviewed_at = NOW(),
                    reviewed_by = %s,
                    rejection_reason = %s
                WHERE id = %s
                  AND status = 'pending'
                """,
                (reviewer_id, rejection_reason, request_id)
            )

            if cursor.rowcount != 1:
                raise ValueError("رد درخواست انجام نشد.")

            connection.commit()

            return True

    except Exception:
        connection.rollback()
        raise

    finally:
        connection.close()


# ایجاد مستقیم حساب کاربری توسط مدیر
def create_user_by_admin(username, password_hash, full_name):

    username = username.strip()
    full_name = full_name.strip()

    if not username or not full_name:
        raise ValueError("نام کاربری و نام نمایشی الزامی هستند.")

    connection = get_connection()

    try:
        with connection.cursor() as cursor:

            cursor.execute(
                """
                INSERT INTO users
                    (username, password_hash, full_name, role, account_status)
                VALUES (%s, %s, %s, 'user', 'active')
                """,
                (username, password_hash, full_name)
            )

            user_id = cursor.lastrowid

            connection.commit()

            return user_id

    except pymysql.err.IntegrityError as error:
        connection.rollback()
        raise ValueError("این نام کاربری قبلاً ثبت شده است.") from error

    except Exception:
        connection.rollback()
        raise

    finally:
        connection.close()


# تغییر وضعیت حساب با بررسی نقش مدیر و جلوگیری از قفل شدن سیستم
def update_user_account_status(actor_id, target_user_id, new_status):

    if new_status not in ("active", "disabled"):
        raise ValueError("وضعیت حساب نامعتبر است.")

    if actor_id == target_user_id:
        raise ValueError("مدیر نمی‌تواند وضعیت حساب خودش را تغییر دهد.")

    connection = get_connection()

    try:
        with connection.cursor() as cursor:

            # قفل حساب درخواست‌دهنده و حساب هدف
            cursor.execute(
                """
                SELECT id, role, account_status
                FROM users
                WHERE id IN (%s, %s)
                ORDER BY id
                FOR UPDATE
                """,
                (actor_id, target_user_id)
            )

            rows = cursor.fetchall()
            accounts = {row[0]: row for row in rows}

            actor = accounts.get(actor_id)
            target = accounts.get(target_user_id)

            if actor is None:
                raise ValueError("حساب مدیر پیدا نشد.")

            if target is None:
                raise ValueError("حساب کاربر پیدا نشد.")

            actor_role = actor[1]
            target_role = target[1]
            current_status = target[2]

            if actor[2] != "active":
                raise ValueError("حساب مدیر فعال نیست.")

            if actor_role not in ("admin", "super_admin"):
                raise PermissionError("دسترسی مدیریتی ندارید.")

            if actor_role == "admin" and target_role != "user":
                raise PermissionError(
                    "مدیر عادی فقط می‌تواند کاربران عادی را مدیریت کند."
                )

            if current_status == new_status:
                connection.commit()
                return True

            # جلوگیری از غیرفعال شدن آخرین مدیر فعال
            if (
                new_status == "disabled"
                and target_role in ("admin", "super_admin")
            ):

                cursor.execute(
                    """
                    SELECT COUNT(*)
                    FROM users
                    WHERE role IN ('admin', 'super_admin')
                      AND account_status = 'active'
                    """
                )

                active_admin_count = cursor.fetchone()[0]

                if active_admin_count <= 1:
                    raise ValueError(
                        "امکان غیرفعال کردن آخرین مدیر فعال وجود ندارد."
                    )

            cursor.execute(
                """
                UPDATE users
                SET
                    account_status = %s,
                    session_version = session_version + 1
                WHERE id = %s
                """,
                (new_status, target_user_id)
            )

            if cursor.rowcount != 1:
                raise ValueError("تغییر وضعیت حساب انجام نشد.")

            connection.commit()

            return True

    except Exception:
        connection.rollback()
        raise

    finally:
        connection.close()

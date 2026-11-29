
import os

import pymysql
from dotenv import load_dotenv


# بارگذاری اطلاعات فایل .env
load_dotenv()


# دریافت تنظیمات اتصال به MySQL
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = int(os.getenv("DB_PORT", 3306))
DB_NAME = os.getenv("DB_NAME")
DB_USER = os.getenv("DB_USER")
DB_PASSWORD = os.getenv("DB_PASSWORD")


# بررسی تنظیمات ضروری دیتابیس
if not all([DB_NAME, DB_USER, DB_PASSWORD]):
    raise RuntimeError(
        "Database environment variables are not configured."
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
        autocommit=False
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


# دریافت اطلاعات کاربر با نام کاربری
def get_user_by_username(username):

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                SELECT id, username, password_hash, full_name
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
                "full_name": result[3]
            }

    finally:

        connection.close()




# دریافت فهرست تمام کاربران ثبت‌نام‌شده همراه آخرین بازدید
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
                    last_seen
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
                    "last_seen": row[3]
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

    # ابتدا بررسی می‌کنیم آیا گفت‌وگو از قبل وجود دارد
    conversation_id = get_private_conversation(user1_id, user2_id)

    if conversation_id is not None:
        return conversation_id

    # اتصال به پایگاه داده
    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            # ساخت گفت‌وگوی خصوصی جدید
            cursor.execute(
                """
                INSERT INTO conversations (conversation_type)
                VALUES ('private')
                """
            )

            # دریافت شناسه گفت‌وگوی ساخته‌شده
            conversation_id = cursor.lastrowid

            # اضافه کردن هر دو کاربر به گفت‌وگو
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
                    user1_id,
                    conversation_id,
                    user2_id
                )
            )

            # ثبت تغییرات در پایگاه داده
            connection.commit()

            return conversation_id

    except Exception:

        # در صورت خطا، تغییرات ثبت‌نشده لغو می‌شوند
        connection.rollback()
        raise

    finally:

        connection.close()



# بررسی عضویت کاربر در یک گفت‌وگو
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



# ذخیره پیام با زمان انقضای ۲۴ ساعته
def save_message(sender_id, conversation_id, content):

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                INSERT INTO messages
                (
                    sender_id,
                    conversation_id,
                    content,
                    expires_at
                )
                VALUES (
                    %s,
                    %s,
                    %s,
                    DATE_ADD(NOW(), INTERVAL 24 HOUR)
                )
                """,
                (sender_id, conversation_id, content)
            )

            connection.commit()

            return cursor.lastrowid

    except Exception:

        connection.rollback()

        raise

    finally:

        connection.close()



# ویرایش پیام توسط فرستنده اصلی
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

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                UPDATE messages

                SET deleted_at = NOW()

                WHERE
                    id = %s
                    AND sender_id = %s
                    AND conversation_id = %s
                    AND deleted_at IS NULL
                    AND expires_at > NOW()
                """,
                (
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




# دریافت تاریخچه پیام‌های منقضی‌نشده
def get_conversation_messages(conversation_id):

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
                  AND messages.expires_at > NOW()
                  AND messages.deleted_at IS NULL
                ORDER BY messages.created_at ASC
                """,
                (conversation_id,)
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



# دریافت تمام گفت‌وگوهای یک کاربر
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
                    other_user.id,
                    other_user.username,
                    other_user.full_name
                FROM conversations AS c

                JOIN conversation_members AS current_member
                    ON c.id = current_member.conversation_id

                LEFT JOIN conversation_members AS other_member
                    ON c.id = other_member.conversation_id
                    AND other_member.user_id != %s

                LEFT JOIN users AS other_user
                    ON other_member.user_id = other_user.id

                WHERE current_member.user_id = %s

                ORDER BY c.created_at DESC
                """,
                (user_id, user_id)
            )

            results = cursor.fetchall()

            conversations = []

            for row in results:

                conversations.append({
                    "conversation_id": row[0],
                    "conversation_type": row[1],
                    "title": row[2],
                    "other_user_id": row[3],
                    "other_username": row[4],
                    "other_full_name": row[5]
                })

            return conversations

    finally:

        connection.close()



def mark_message_delivered(message_id, user_id):

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                INSERT INTO message_receipts (
                    message_id,
                    user_id,
                    delivered_at
                )
                VALUES (%s, %s, NOW())

                ON DUPLICATE KEY UPDATE
                    delivered_at = COALESCE(
                        delivered_at,
                        NOW()
                    )
                """,
                (message_id, user_id)
            )

        connection.commit()

        return True

    finally:

        connection.close()




def mark_message_read(message_id, user_id):

    connection = get_connection()

    try:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                INSERT INTO message_receipts (
                    message_id,
                    user_id,
                    delivered_at,
                    read_at
                )

                SELECT
                    m.id,
                    %s,
                    NOW(),
                    NOW()

                FROM messages AS m

                JOIN conversation_members AS cm
                    ON m.conversation_id = cm.conversation_id

                WHERE
                    m.id = %s
                    AND cm.user_id = %s
                    AND m.sender_id != %s
                    AND m.expires_at > NOW()

                ON DUPLICATE KEY UPDATE

                    delivered_at = COALESCE(
                        delivered_at,
                        NOW()
                    ),

                    read_at = COALESCE(
                        read_at,
                        NOW()
                    )
                """,
                (
                    user_id,
                    message_id,
                    user_id,
                    user_id
                )
            )

            affected_rows = cursor.rowcount

        connection.commit()

        return affected_rows > 0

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
                    m.expires_at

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
                "expires_at": result[3]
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
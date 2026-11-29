
import json
import asyncio
import os

from datetime import datetime
from contextlib import asynccontextmanager

from dotenv import load_dotenv

from fastapi import (
    FastAPI,
    HTTPException,
    Request,
    WebSocket,
    WebSocketDisconnect
)

from fastapi.middleware.cors import CORSMiddleware

from pydantic import BaseModel, Field

from starlette.middleware.sessions import SessionMiddleware

from security import hash_password, verify_password

from database import (
    get_user_id,
    get_private_conversation,
    get_or_create_private_conversation,
    get_user_conversations,
    is_conversation_member,
    save_message,
    get_conversation_messages,
    delete_expired_messages,
    register_user,
    get_user_by_username,
    get_all_users,
    update_last_seen,
    mark_message_delivered,
    mark_message_read,
    get_message_sender_info,
    edit_message,
    delete_message,
    get_conversation_members,
    search_conversation_messages,
    get_message_receipts
)


# ==========================================
# 1. بارگذاری تنظیمات محیطی
# ==========================================

load_dotenv()

SESSION_SECRET_KEY = os.getenv("SESSION_SECRET_KEY")

if not SESSION_SECRET_KEY:
    raise RuntimeError(
        "SESSION_SECRET_KEY is not configured"
    )


# ==========================================
# 2. حذف خودکار پیام‌های منقضی‌شده
# ==========================================

async def auto_delete_messages():

    while True:

        try:

            deleted_count = await asyncio.to_thread(
                delete_expired_messages
            )

            if deleted_count > 0:

                print(
                    f"{deleted_count} پیام منقضی‌شده حذف شد."
                )

        except Exception as error:

            print(
                "خطا در حذف خودکار پیام‌ها:",
                error
            )

        await asyncio.sleep(30)


# ==========================================
# 3. مدیریت شروع و توقف سرور
# ==========================================

@asynccontextmanager
async def lifespan(app: FastAPI):

    task = asyncio.create_task(
        auto_delete_messages()
    )

    print("وظیفه حذف خودکار پیام‌ها شروع شد.")

    yield

    task.cancel()

    try:

        await task

    except asyncio.CancelledError:

        print("وظیفه حذف خودکار متوقف شد.")


# ==========================================
# 4. ساخت برنامه FastAPI
# ==========================================

app = FastAPI(lifespan=lifespan)


# ==========================================
# 5. تنظیم CORS
# ==========================================

app.add_middleware(
    CORSMiddleware,

    allow_origins=[
        "http://127.0.0.1:5500"
    ],

    allow_credentials=True,

    allow_methods=["*"],

    allow_headers=["*"]
)


# ==========================================
# 6. مدیریت نشست کاربران
# ==========================================

app.add_middleware(
    SessionMiddleware,

    secret_key=SESSION_SECRET_KEY,

    session_cookie="chat_session",

    max_age=86400,

    same_site="lax",

    https_only=False
)


# ==========================================
# 7. مدل اطلاعات ثبت‌نام
# ==========================================

class RegisterData(BaseModel):

    username: str = Field(
        min_length=3,
        max_length=50
    )

    password: str = Field(
        min_length=8,
        max_length=128
    )

    full_name: str = Field(
        min_length=2,
        max_length=100
    )


# ==========================================
# 8. مدل اطلاعات ورود
# ==========================================

class LoginData(BaseModel):

    username: str = Field(
        min_length=3,
        max_length=50
    )

    password: str = Field(
        min_length=8,
        max_length=128
    )


# ==========================================
# 9. ثبت‌نام کاربر
# ==========================================

@app.post("/register")
async def register(data: RegisterData):

    username = data.username.strip()

    full_name = data.full_name.strip()

    if not username or not full_name:

        raise HTTPException(
            status_code=400,
            detail="نام کاربری و نام کامل الزامی هستند."
        )

    existing_user = await asyncio.to_thread(
        get_user_by_username,
        username
    )

    if existing_user:

        raise HTTPException(
            status_code=409,
            detail="این نام کاربری قبلاً ثبت شده است."
        )

    hashed_password = hash_password(
        data.password
    )

    user_id = await asyncio.to_thread(
        register_user,
        username,
        hashed_password,
        full_name
    )

    return {
        "message": "ثبت‌نام با موفقیت انجام شد.",
        "user_id": user_id,
        "username": username
    }


# ==========================================
# 10. ورود کاربر
# ==========================================

@app.post("/login")
async def login(
    data: LoginData,
    request: Request
):

    username = data.username.strip()

    user = await asyncio.to_thread(
        get_user_by_username,
        username
    )

    if user is None:

        raise HTTPException(
            status_code=401,
            detail="نام کاربری یا رمز عبور اشتباه است."
        )

    password_is_valid = verify_password(
        data.password,
        user["password_hash"]
    )

    if not password_is_valid:

        raise HTTPException(
            status_code=401,
            detail="نام کاربری یا رمز عبور اشتباه است."
        )

    request.session.clear()

    request.session["user_id"] = user["id"]

    request.session["username"] = user["username"]

    request.session["full_name"] = user["full_name"]

    return {
        "message": "ورود با موفقیت انجام شد.",
        "user_id": user["id"],
        "username": user["username"],
        "full_name": user["full_name"]
    }


# ==========================================
# 11. دریافت اطلاعات کاربر واردشده
# ==========================================

@app.get("/me")
async def get_current_user(request: Request):

    user_id = request.session.get("user_id")

    if user_id is None:

        raise HTTPException(
            status_code=401,
            detail="ابتدا وارد حساب کاربری شوید."
        )

    return {
        "user_id": user_id,
        "username": request.session.get("username"),
        "full_name": request.session.get("full_name")
    }


# ==========================================
# 12. خروج کاربر
# ==========================================

@app.post("/logout")
async def logout(request: Request):

    request.session.clear()

    return {
        "message": "با موفقیت از حساب کاربری خارج شدید."
    }


# ==========================================
# 13. نگهداری اتصال کاربران آنلاین
# ==========================================

# ساختار:
#
# connected_clients = {
#
#     "testuser01": {
#         connection_id_1: websocket_1,
#         connection_id_2: websocket_2
#     }
#
# }

connected_clients = {}



# ==========================================
# 15. ارسال اطلاعات به تمام اتصال‌های یک کاربر
# ==========================================


async def send_to_user(username, data, exclude_websocket=None):

    # دریافت تمام اتصال‌های کاربر

    connections = list(
        connected_clients.get(
            username,
            {}
        ).values()
    )

    if not connections:

        return 0

    # تبدیل اطلاعات به JSON

    message = json.dumps(
        data,
        ensure_ascii=False
    )

    # شمارش ارسال‌های موفق

    successful_sends = 0

    # ارسال پیام به تمام اتصال‌های کاربر

    for websocket in connections:

        # رد کردن اتصال مستثناشده (تب مبدأ)

        if websocket is exclude_websocket:

            continue

        try:

            await websocket.send_text(message)

            successful_sends += 1

        except (
            WebSocketDisconnect,
            RuntimeError
        ):

            continue

    return successful_sends



# ==========================================
# 16. ارسال فهرست کاربران آنلاین و آخرین بازدید
# ==========================================

async def send_online_users():

    # دریافت کاربران ثبت‌نام‌شده از دیتابیس

    all_users = await asyncio.to_thread(
        get_all_users
    )

    # دریافت نام کاربران متصل

    online_usernames = set(
        connected_clients.keys()
    )

    # آماده‌سازی اطلاعات کاربران

    users_data = []

    for user in all_users:

        # دریافت زمان آخرین بازدید

        last_seen = user["last_seen"]

        # تبدیل تاریخ به رشته قابل ارسال در JSON

        if last_seen is not None:

            last_seen = last_seen.isoformat()

        users_data.append({

            "id": user["id"],

            "username": user["username"],

            "full_name": user["full_name"],

            "is_online": (
                user["username"] in online_usernames
            ),

            "last_seen": last_seen

        })

    # آماده‌سازی پیام ارسالی

    data = {
        "type": "online_users",
        "users": users_data
    }

    # ارسال اطلاعات به تمام کاربران و تمام اتصال‌های آن‌ها

    for username in list(connected_clients.keys()):

        await send_to_user(
            username,
            data
        )


# ==========================================
# 17. ارسال تاریخچه پیام‌ها
# ==========================================

async def send_message_history(
    websocket,
    username
):

    print(
        f"شروع دریافت تاریخچه برای: {username}"
    )

    user_id = await asyncio.to_thread(
        get_user_id,
        username
    )

    print(
        f"شناسه {username}: {user_id}"
    )

    if user_id is None:

        print(
            "کاربر در دیتابیس پیدا نشد."
        )

        return

    conversations = await asyncio.to_thread(
        get_user_conversations,
        user_id
    )

    print(
        f"تعداد گفت‌وگوهای {username}: "
        f"{len(conversations)}"
    )

    for conversation in conversations:

        conversation_id = conversation[
            "conversation_id"
        ]

        other_username = conversation[
            "other_username"
        ]

        print(
            f"دریافت تاریخچه گفت‌وگو با: "
            f"{other_username or conversation['title']}"
        )

        history = await asyncio.to_thread(
            get_conversation_messages,
            conversation_id
        )

        print(
            "تعداد پیام‌های تاریخچه:",
            len(history)
        )

        # استخراج شناسه پیام‌های ارسالی کاربر فعلی

        sent_message_ids = [

            message["id"]

            for message in history

            if message["sender_id"] == user_id

        ]

        # دریافت رسیدهای پیام‌های ارسالی از دیتابیس

        receipts = await asyncio.to_thread(
            get_message_receipts,
            sent_message_ids,
            conversation["other_user_id"]
        )

        messages_data = []

        for message in history:

            # دریافت رسید مربوط به پیام

            receipt = receipts.get(
                message["id"],
                {}
            )

            # تعیین وضعیت پیام ارسالی

            if message["sender_id"] == user_id:

                if receipt.get("read_at"):

                    delivery_status = "read"

                elif receipt.get("delivered_at"):

                    delivery_status = "delivered"

                else:

                    delivery_status = "sent"

            else:

                delivery_status = None

            messages_data.append({

                **message,

                "created_at": message[
                    "created_at"
                ].isoformat(),

                "expires_at": message[
                    "expires_at"
                ].isoformat(),

                "edited_at": (
                    message["edited_at"].isoformat()
                    if message["edited_at"]
                    else None
                ),

                "delivery_status": delivery_status

            })

        data = {

            "type": "message_history",

            "conversation_id": conversation_id,

            "conversation_type": conversation[
                "conversation_type"
            ],

            "title": conversation["title"],

            "other_username": other_username,

            "other_full_name": conversation[
                "other_full_name"
            ],

            "messages": messages_data

        }

        await websocket.send_text(
            json.dumps(
                data,
                ensure_ascii=False
            )
        )

        print(
            f"تاریخچه گفت‌وگوی {username} و "
            f"{other_username or conversation['title']} ارسال شد."
        )


# ==========================================
# 18. مدیریت تأیید تحویل پیام
# ==========================================


async def handle_delivery_confirmation(
    username,
    data
):

    message_id = data.get("message_id")

    # بررسی معتبر بودن شناسه پیام

    if (
        not isinstance(message_id, int)
        or isinstance(message_id, bool)
    ):

        return None

    try:

        # دریافت اطلاعات پیام از دیتابیس

        message_info = await asyncio.to_thread(
            get_message_sender_info,
            message_id
        )

        if message_info is None:

            return None

        # دریافت شناسه فرستنده و گفت‌وگوی پیام

        sender_id = message_info["sender_id"]

        sender_username = message_info["username"]

        conversation_id = message_info["conversation_id"]

        expires_at = message_info["expires_at"]

        # دریافت شناسه کاربری تأییدکننده

        recipient_id = await asyncio.to_thread(
            get_user_id,
            username
        )

        if recipient_id is None:

            return None

        # فرستنده نمی‌تواند رسید تحویل پیام خودش را ثبت کند

        if recipient_id == sender_id:

            print(
                f"تأیید تحویل غیرمجاز برای پیام "
                f"{message_id} از طرف فرستنده"
            )

            return None

        # بررسی عضویت تأییدکننده در گفت‌وگوی پیام

        is_member = await asyncio.to_thread(
            is_conversation_member,
            recipient_id,
            conversation_id
        )

        if not is_member:

            print(
                f"تأیید تحویل غیرمجاز برای پیام "
                f"{message_id} از طرف {username}"
            )

            return None

        # بررسی منقضی نشدن پیام

        if expires_at <= datetime.now():

            print(
                f"پیام {message_id} منقضی شده است."
            )

            return None

        # ثبت رسید تحویل در دیتابیس

        await asyncio.to_thread(
            mark_message_delivered,
            message_id,
            recipient_id
        )

        print(
            f"رسید تحویل پیام {message_id} "
            f"برای {username} در دیتابیس ثبت شد."
        )

        delivery_data = {

            "type": "message_delivered",

            "message_id": message_id,

            "delivered_by": username

        }

        # ارسال رسید به تمام اتصال‌های فرستنده

        successful_sends = await send_to_user(
            sender_username,
            delivery_data
        )

        if successful_sends > 0:

            print(
                f"رسید تحویل پیام {message_id} "
                f"به {successful_sends} اتصال از "
                f"{sender_username} ارسال شد."
            )

            return True

        return None

    except Exception as error:

        print(
            f"خطا در ثبت رسید تحویل پیام {message_id}: "
            f"{error}"
        )

        return None



# ==========================================
# 19. مدیریت تأیید خوانده‌شدن پیام
# ==========================================

async def handle_read_confirmation(
    username,
    user_id,
    data
):

    message_id = data.get("message_id")

    if (
        not isinstance(message_id, int)
        or isinstance(message_id, bool)
    ):

        return None

    try:

        # ثبت زمان خواندن در دیتابیس

        is_read = await asyncio.to_thread(
            mark_message_read,
            message_id,
            user_id
        )

        if not is_read:

            return None

        # دریافت اطلاعات واقعی فرستنده

        sender_info = await asyncio.to_thread(
            get_message_sender_info,
            message_id
        )

        if sender_info is None:

            return None

        sender_username = sender_info["username"]

        read_data = {

            "type": "message_read",

            "message_id": message_id,

            "read_by": username

        }

        # ارسال رسید خواندن به تمام اتصال‌های فرستنده

        successful_sends = await send_to_user(
            sender_username,
            read_data
        )

        if successful_sends == 0:

            print(
                f"فرستنده {sender_username} "
                f"در حال حاضر اتصال فعالی ندارد."
            )

        print(
            f"پیام {message_id} توسط "
            f"{username} خوانده شد."
        )

        return True

    except Exception as error:

        print(
            f"خطا در ثبت خواندن پیام {message_id}: "
            f"{error}"
        )

        return None

# ==========================================
# 20. مدیریت ویرایش پیام
# ==========================================

async def handle_message_edit(
    username,
    user_id,
    data
):

    message_id = data.get("message_id")
    new_content = data.get("content")

    # بررسی شناسه پیام

    if (
        not isinstance(message_id, int)
        or isinstance(message_id, bool)
        or message_id <= 0
    ):

        return None

    # بررسی محتوای جدید

    if not isinstance(new_content, str):

        return None

    new_content = new_content.strip()

    if not new_content:

        return None

    try:

        # دریافت اطلاعات واقعی پیام

        message_info = await asyncio.to_thread(
            get_message_sender_info,
            message_id
        )

        if message_info is None:

            return None

        conversation_id = message_info[
            "conversation_id"
        ]

        # بررسی مالکیت پیام

        if message_info["sender_id"] != user_id:

            return None

        # بررسی عضویت کاربر در گفت‌وگو

        is_member = await asyncio.to_thread(
            is_conversation_member,
            user_id,
            conversation_id
        )

        if not is_member:

            return None

        # ویرایش پیام در دیتابیس

        updated = await asyncio.to_thread(
            edit_message,
            message_id,
            user_id,
            conversation_id,
            new_content
        )

        if not updated:

            return None

        # دریافت اعضای گفت‌وگو

        members = await asyncio.to_thread(
            get_conversation_members,
            conversation_id
        )

        # ساخت رویداد ویرایش پیام

        edit_data = {

            "type": "message_edited",

            "message_id": message_id,

            "conversation_id": conversation_id,

            "sender_id": user_id,

            "content": new_content,

            "edited_at": datetime.now().isoformat()

        }

        # انتشار تغییر برای تمام اعضای گفت‌وگو

        for member in members:

            await send_to_user(
                member["username"],
                edit_data
            )

        print(
            f"پیام {message_id} توسط "
            f"{username} ویرایش شد."
        )

        return True

    except Exception as error:

        print(
            f"خطا در ویرایش پیام {message_id}: "
            f"{error}"
        )

        return None




# ==========================================
# 21. مدیریت حذف پیام
# ==========================================

async def handle_message_delete(
    username,
    user_id,
    data
):

    message_id = data.get("message_id")

    # بررسی شناسه پیام

    if (
        not isinstance(message_id, int)
        or isinstance(message_id, bool)
        or message_id <= 0
    ):

        return None

    try:

        # دریافت اطلاعات واقعی پیام

        message_info = await asyncio.to_thread(
            get_message_sender_info,
            message_id
        )

        if message_info is None:

            return None

        conversation_id = message_info[
            "conversation_id"
        ]

        # بررسی مالکیت پیام

        if message_info["sender_id"] != user_id:

            return None

        # بررسی عضویت کاربر در گفت‌وگو

        is_member = await asyncio.to_thread(
            is_conversation_member,
            user_id,
            conversation_id
        )

        if not is_member:

            return None

        # حذف نرم پیام در دیتابیس

        deleted = await asyncio.to_thread(
            delete_message,
            message_id,
            user_id,
            conversation_id
        )

        if not deleted:

            return None

        # دریافت اعضای گفت‌وگو

        members = await asyncio.to_thread(
            get_conversation_members,
            conversation_id
        )

        # ساخت رویداد حذف پیام

        delete_data = {

            "type": "message_deleted",

            "message_id": message_id,

            "conversation_id": conversation_id,

            "sender_id": user_id,

            "deleted_at": datetime.now().isoformat()

        }

        # انتشار حذف برای تمام اعضای گفت‌وگو

        for member in members:

            await send_to_user(
                member["username"],
                delete_data
            )

        print(
            f"پیام {message_id} توسط "
            f"{username} حذف شد."
        )

        return True

    except Exception as error:

        print(
            f"خطا در حذف پیام {message_id}: "
            f"{error}"
        )

        return None




# ==========================================
# 22. مدیریت جست‌وجو در پیام‌ها
# ==========================================

async def handle_message_search(
    username,
    user_id,
    data
):

    # دریافت شناسه گفت‌وگو

    conversation_id = data.get("conversation_id")

    # دریافت عبارت جست‌وجو

    keyword = data.get("keyword")

    # بررسی معتبر بودن شناسه گفت‌وگو

    if (
        not isinstance(conversation_id, int)
        or isinstance(conversation_id, bool)
        or conversation_id <= 0
    ):

        return None

    # بررسی معتبر بودن عبارت جست‌وجو

    if not isinstance(keyword, str):

        return None

    keyword = keyword.strip()

    if not keyword or len(keyword) > 200:

        return None

    try:

        # بررسی عضویت کاربر در گفت‌وگو

        is_member = await asyncio.to_thread(
            is_conversation_member,
            user_id,
            conversation_id
        )

        if not is_member:

            return None

        # جست‌وجو در پایگاه داده

        results = await asyncio.to_thread(
            search_conversation_messages,
            user_id,
            conversation_id,
            keyword
        )

        # آماده‌سازی نتایج برای ارسال از طریق WebSocket

        search_results = []

        for message in results:

            search_results.append({

                "id": message["id"],

                "sender_id": message["sender_id"],

                "conversation_id": message["conversation_id"],

                "content": message["content"],

                "created_at": (
                    message["created_at"].isoformat()
                    if message["created_at"]
                    else None
                ),

                "edited_at": (
                    message["edited_at"].isoformat()
                    if message["edited_at"]
                    else None
                ),

                "username": message["username"],

                "full_name": message["full_name"]

            })

        # ساخت پاسخ جست‌وجو

        response = {

            "type": "search_results",

            "conversation_id": conversation_id,

            "keyword": keyword,

            "results": search_results

        }

        # ارسال نتایج فقط به کاربر درخواست‌دهنده

        await send_to_user(
            username,
            response
        )

        print(
            f"جست‌وجوی عبارت «{keyword}» "
            f"توسط {username} انجام شد. "
            f"تعداد نتایج: {len(search_results)}"
        )

        return True

    except Exception as error:

        print(
            f"خطا در جست‌وجوی پیام‌ها: {error}"
        )

        return None


# ==========================================
# 20. اتصال WebSocket و احراز هویت
# ==========================================

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):

    # دریافت اطلاعات نشست

    session = websocket.scope.get(
        "session",
        {}
    )

    user_id = session.get("user_id")

    # بررسی ورود کاربر

    if not user_id:

        await websocket.close(
            code=1008
        )

        return

    # دریافت اطلاعات واقعی کاربر از دیتابیس

    user = await asyncio.to_thread(
        get_user_by_username,
        session.get("username")
    )

    if (
        user is None
        or user["id"] != user_id
    ):

        await websocket.close(
            code=1008
        )

        return

    username = user["username"]

    # پذیرش اتصال

    await websocket.accept()

    # ایجاد دیکشنری اتصال‌های کاربر در صورت نیاز

    if username not in connected_clients:

        connected_clients[username] = {}

    # ثبت اتصال جدید با شناسه مخصوص خودش

    connection_id = id(websocket)

    connected_clients[username][connection_id] = websocket

    print(
        f"{username} متصل شد. "
        f"تعداد اتصال‌ها: "
        f"{len(connected_clients[username])}"
    )

    try:

        # ارسال کاربران آنلاین

        await send_online_users()

        # ارسال تاریخچه

        await send_message_history(
            websocket,
            username
        )

        # حلقه دریافت پیام‌ها

        while True:

            message = await websocket.receive_text()

            # تبدیل JSON

            try:

                data = json.loads(message)

            except json.JSONDecodeError:

                await websocket.send_text(
                    "ساختار پیام نامعتبر است."
                )

                continue

            # بررسی دیکشنری بودن اطلاعات

            if not isinstance(data, dict):

                await websocket.send_text(
                    "اطلاعات پیام نامعتبر است."
                )

                continue

            # ==================================
            # دریافت تأیید تحویل
            # ==================================

            if data.get("type") == "message_delivered":

                await handle_delivery_confirmation(
                    username,
                    data
                )

                continue

            # ==================================
            # دریافت تأیید خوانده‌شدن پیام
            # ==================================

            if data.get("type") == "message_read":

                await handle_read_confirmation(
                    username,
                    user_id,
                    data
                )

                continue


            # ==================================
            # دریافت درخواست ویرایش پیام
            # ==================================

            if data.get("type") == "message_edit":

                await handle_message_edit(
                    username,
                    user_id,
                    data
                )

                continue



            
            # ==================================
            # دریافت درخواست حذف پیام
            # ==================================

            if data.get("type") == "message_delete":

                await handle_message_delete(
                    username,
                    user_id,
                    data
                )

                continue

        

            # ==================================
            # دریافت درخواست جست‌وجوی پیام
            # ==================================

            if data.get("type") == "message_search":

                await handle_message_search(
                    username,
                    user_id,
                    data
                )

                continue


            # ==================================
            # دریافت وضعیت تایپ کاربر
            # ==================================

            if data.get("type") == "typing":

                # دریافت نام کاربری گیرنده

                target_username = data.get(
                    "target"
                )

                # دریافت وضعیت تایپ

                is_typing = data.get(
                    "is_typing"
                )

                # بررسی معتبر بودن اطلاعات

                if (
                    not isinstance(target_username, str)
                    or not isinstance(is_typing, bool)
                ):

                    continue

                target_username = target_username.strip()

                # جلوگیری از ارسال وضعیت تایپ به خود

                if (
                    not target_username
                    or target_username == username
                ):

                    continue

                # دریافت شناسه گیرنده

                target_id = await asyncio.to_thread(
                    get_user_id,
                    target_username
                )

                if target_id is None:

                    continue

                # بررسی وجود گفت‌وگوی خصوصی

                conversation_id = await asyncio.to_thread(
                    get_private_conversation,
                    user_id,
                    target_id
                )

                if conversation_id is None:

                    continue

                # بررسی عضویت فرستنده

                sender_member = await asyncio.to_thread(
                    is_conversation_member,
                    user_id,
                    conversation_id
                )

                # بررسی عضویت گیرنده

                target_member = await asyncio.to_thread(
                    is_conversation_member,
                    target_id,
                    conversation_id
                )

                if (
                    not sender_member
                    or not target_member
                ):

                    continue

                # آماده‌سازی اطلاعات وضعیت تایپ

                typing_data = {

                    "type": "typing",

                    "username": username,

                    "is_typing": is_typing

                }

                # ارسال وضعیت تایپ به تمام اتصال‌های گیرنده

                successful_typing_sends = await send_to_user(
                    target_username,
                    typing_data
                )

                # ثبت گزارش ارسال وضعیت تایپ

                print(
                    f"وضعیت تایپ از {username} به {target_username} "
                    f"ارسال شد. "
                    f"وضعیت: {is_typing} | "
                    f"تعداد اتصال‌های دریافت‌کننده: "
                    f"{successful_typing_sends}"
                )

                continue

            # ==================================
            # دریافت پیام معمولی
            # ==================================

            target_username = data.get(
                "target"
            )

            message_text = data.get(
                "message"
            )

            # بررسی نوع اطلاعات

            if (
                not isinstance(target_username, str)
                or not isinstance(message_text, str)
            ):

                await websocket.send_text(
                    "اطلاعات پیام نامعتبر است."
                )

                continue

            target_username = target_username.strip()

            message_text = message_text.strip()

            # بررسی خالی نبودن اطلاعات

            if (
                not target_username
                or not message_text
            ):

                await websocket.send_text(
                    "نام کاربری مقصد و متن پیام الزامی است."
                )

                continue

            # جلوگیری از ارسال به خود

            if target_username == username:

                await websocket.send_text(
                    "نمی‌توانی به خودت پیام بدهی."
                )

                continue

            # دریافت شناسه فرستنده

            sender_id = await asyncio.to_thread(
                get_user_id,
                username
            )

            # دریافت شناسه گیرنده

            target_id = await asyncio.to_thread(
                get_user_id,
                target_username
            )

            if sender_id is None:

                await websocket.send_text(
                    "کاربر فرستنده در دیتابیس وجود ندارد."
                )

                continue

            if target_id is None:

                await websocket.send_text(
                    "کاربر مقصد در دیتابیس وجود ندارد."
                )

                continue

            # پیدا کردن یا ساخت گفت‌وگوی خصوصی

            conversation_id = await asyncio.to_thread(
                get_or_create_private_conversation,
                sender_id,
                target_id
            )

            print(
                "شناسه گفت‌وگوی خصوصی:",
                conversation_id
            )

            # بررسی عضویت فرستنده

            sender_member = await asyncio.to_thread(
                is_conversation_member,
                sender_id,
                conversation_id
            )

            # بررسی عضویت گیرنده

            target_member = await asyncio.to_thread(
                is_conversation_member,
                target_id,
                conversation_id
            )

            if (
                not sender_member
                or not target_member
            ):

                await websocket.send_text(
                    "عضویت کاربران در گفت‌وگو تأیید نشد."
                )

                continue

            # ذخیره پیام در دیتابیس

            message_id = await asyncio.to_thread(
                save_message,
                sender_id,
                conversation_id,
                message_text
            )

            print(
                f"پیام شماره {message_id} "
                f"در دیتابیس ذخیره شد."
            )

            # آماده‌سازی اطلاعات پیام

            message_data = {

                "type": "new_message",

                "id": message_id,

                "sender_id": sender_id,

                "username": username,

                "full_name": user["full_name"],

                "conversation_id": conversation_id,

                "content": message_text,

                "created_at": datetime.now().isoformat()

            }

            # آماده‌سازی پیام برای نمایش در صفحه فرستنده

            sender_message_data = message_data.copy()

            sender_message_data["type"] = "message_sent"

            # ارسال پیام به تمام اتصال‌های فرستنده به جز تب مبدأ

            successful_sender_sends = await send_to_user(
                username,
                sender_message_data,
                exclude_websocket=websocket
            )

            # ارسال پیام به تب مبدأ

            await websocket.send_text(
                json.dumps(
                    sender_message_data,
                    ensure_ascii=False
                )
            )

            

            # ارسال پیام به تمام اتصال‌های گیرنده

            successful_sends = await send_to_user(
                target_username,
                message_data
            )

            if successful_sends > 0:

                print(
                    f"{username} به {target_username} پیام داد. "
                    f"تعداد اتصال‌های دریافت‌کننده: "
                    f"{successful_sends}"
                )

            else:

                

                await websocket.send_text(
                    "پیام ذخیره شد؛ "
                    "کاربر مقصد در حال حاضر آنلاین نیست."
                )

    except WebSocketDisconnect:

        print(
            f"{username} قطع شد"
        )

    finally:

        # پیدا کردن اتصال‌های فعلی کاربر

        user_connections = connected_clients.get(
            username
        )

        if user_connections is not None:

            # حذف فقط همین اتصال

            user_connections.pop(
                connection_id,
                None
            )

            # بررسی باقی ماندن اتصال‌های دیگر

            if not user_connections:

                # حذف کاربر از فهرست آنلاین

                connected_clients.pop(
                    username,
                    None
                )

                print(
                    f"آخرین اتصال {username} قطع شد."
                )

                # ثبت زمان آخرین بازدید فقط پس از قطع آخرین اتصال

                try:

                    await asyncio.to_thread(
                        update_last_seen,
                        username
                    )

                    print(
                        f"آخرین بازدید {username} ثبت شد."
                    )

                except Exception as error:

                    print(
                        f"خطا در ثبت آخرین بازدید {username}:",
                        error
                    )

                # تأییدهای در انتظار را حذف نمی‌کنیم.
                # ممکن است گیرنده یا فرستنده دوباره متصل شود.

                print(
                    f"{username} از فهرست کاربران آنلاین حذف شد."
                )

                # به‌روزرسانی وضعیت کاربران

                await send_online_users()

            else:

                print(
                    f"یک اتصال از {username} قطع شد. "
                    f"تعداد اتصال‌های باقی‌مانده: "
                    f"{len(user_connections)}"
                )

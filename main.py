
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

connected_clients = {}


# ==========================================
# 14. نگهداری تأییدهای در انتظار
# ==========================================

# ساختار:
#
# message_id: (sender_username, recipient_username)
#
# این اطلاعات فعلاً در حافظه سرور نگهداری می‌شوند.

pending_deliveries = {}



# ارسال فهرست تمام کاربران همراه وضعیت آنلاین و آخرین بازدید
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

    # ارسال فهرست برای کاربران متصل
    for client in list(
        connected_clients.values()
    ):

        try:

            await client.send_text(
                json.dumps(
                    data,
                    ensure_ascii=False
                )
            )

        except (
            WebSocketDisconnect,
            RuntimeError
        ):

            continue



# ==========================================
# 16. ارسال تاریخچه پیام‌ها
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
# 17. مدیریت تأیید تحویل پیام
# ==========================================

async def handle_delivery_confirmation(
    username,
    data
):

    message_id = data.get("message_id")

    # بررسی شناسه پیام

    if (
        not isinstance(message_id, int)
        or isinstance(message_id, bool)
    ):

        return None

    # پیدا کردن تأیید در انتظار

    delivery = pending_deliveries.get(
        message_id
    )

    if delivery is None:

        return None

    sender_username, recipient_username = delivery

    # فقط گیرنده اصلی اجازه تأیید دارد

    if username != recipient_username:

        print(
            f"تأیید غیرمجاز برای پیام {message_id} "
            f"از طرف {username}"
        )

        return None


    # دریافت شناسه گیرنده از دیتابیس

    recipient_id = get_user_id(username)

    if recipient_id is None:

        return None

    # ثبت زمان تحویل پیام در دیتابیس

    try:

        mark_message_delivered(
            message_id,
            recipient_id
        )

        print(
            f"رسید تحویل پیام {message_id} "
            f"برای {username} در دیتابیس ثبت شد."
        )

    except Exception as error:

        print(
            f"خطا در ثبت رسید تحویل پیام {message_id}: "
            f"{error}"
        )

        return None


    # پیدا کردن اتصال فرستنده

    sender_socket = connected_clients.get(
        sender_username
    )

    if sender_socket is None:

        pending_deliveries.pop(
            message_id,
            None
        )

        return None

    delivery_data = {

        "type": "message_delivered",

        "message_id": message_id,

        "delivered_by": username

    }

    try:

        await sender_socket.send_text(
            json.dumps(
                delivery_data,
                ensure_ascii=False
            )
        )

        # حذف تأیید پس از ارسال موفق

        pending_deliveries.pop(
            message_id,
            None
        )

        print(
            f"پیام {message_id} به "
            f"{sender_username} تحویل داده شد."
        )

        return True

    except (
        WebSocketDisconnect,
        RuntimeError
    ):

        pending_deliveries.pop(
            message_id,
            None
        )

        return None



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

        # پیدا کردن اتصال فرستنده

        sender_socket = connected_clients.get(
            sender_username
        )

        # اطلاع‌رسانی به فرستنده

        if sender_socket is not None:

            read_data = {
                "type": "message_read",
                "message_id": message_id,
                "read_by": username
            }

            try:

                await sender_socket.send_text(
                    json.dumps(
                        read_data,
                        ensure_ascii=False
                    )
                )

            except (
                WebSocketDisconnect,
                RuntimeError
            ):

                print(
                    f"ارسال رسید خواندن پیام "
                    f"{message_id} ناموفق بود."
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
# 18. اتصال WebSocket و احراز هویت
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

    # ثبت اتصال کاربر

    connected_clients[username] = websocket

    print(
        f"{username} متصل شد"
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

            # پیدا کردن اتصال گیرنده

            target = connected_clients.get(
                target_username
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

            message_json = json.dumps(
                message_data,
                ensure_ascii=False
            )



            # آماده‌سازی پیام برای نمایش در صفحه فرستنده

            sender_message_data = message_data.copy()

            sender_message_data["type"] = "message_sent"


            # تبدیل پیام به JSON

            sender_message_json = json.dumps(
                sender_message_data,
                ensure_ascii=False
            )


            # ارسال پیام به فرستنده

            await websocket.send_text(
                sender_message_json
            )
            

            # ارسال پیام به گیرنده

            if target:

                try:

                    # ثبت تأیید در انتظار

                    pending_deliveries[message_id] = (
                        username,
                        target_username
                    )

                    await target.send_text(
                        message_json
                    )

                    print(
                        f"{username} به "
                        f"{target_username} پیام داد"
                    )

                except (
                    WebSocketDisconnect,
                    RuntimeError
                ):

                    # حذف تأیید ناموفق

                    pending_deliveries.pop(
                        message_id,
                        None
                    )

                    # حذف اتصال خراب گیرنده

                    if connected_clients.get(
                        target_username
                    ) is target:

                        connected_clients.pop(
                            target_username,
                            None
                        )

                    await websocket.send_text(
                        "پیام ذخیره شد؛ "
                        "ارتباط با گیرنده برقرار نیست."
                    )

                    await send_online_users()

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

        # حذف اتصال فقط در صورتی که متعلق به همین WebSocket باشد

        if connected_clients.get(username) is websocket:

            connected_clients.pop(
                username,
                None
            )

            # ثبت زمان آخرین بازدید کاربر در دیتابیس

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

            # حذف تأییدهای مربوط به این اتصال

            for message_id, delivery in list(
                pending_deliveries.items()
            ):

                sender_username, recipient_username = delivery

                if (
                    sender_username == username
                    or recipient_username == username
                ):

                    pending_deliveries.pop(
                        message_id,
                        None
                    )

            print(
                f"اتصال {username} از فهرست آنلاین حذف شد."
            )

            # به‌روزرسانی وضعیت کاربران

            await send_online_users()


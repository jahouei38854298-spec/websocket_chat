
import json
import asyncio
import os
import time
import uuid
from pathlib import Path

from PIL import Image, ImageOps, UnidentifiedImageError

from datetime import datetime
from contextlib import asynccontextmanager

from dotenv import load_dotenv

from logging_config import setup_logging

from fastapi import (
    FastAPI,
    HTTPException,
    Request,
    WebSocket,
    WebSocketDisconnect,
    UploadFile,
    File,
    Form
)

from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse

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
    delete_expired_messages_with_attachments,
    get_attachment_cleanup_jobs,
    delete_attachment_cleanup_job,
    update_attachment_cleanup_job_error,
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
    get_message_receipts,
    save_message_attachment,
    save_message_with_attachment,
    get_attachments_for_messages,
    get_attachment_for_download,
    get_conversation_info,
    create_group_conversation,
    add_group_members,
    create_notification,
    get_unread_notification_count,
    get_user_notifications,
    mark_notification_read,
    mark_all_notifications_read,
    mark_notifications_read_by_message,
    get_reply_preview,
    get_message_reactions,
    set_message_reaction,
    remove_message_reaction,
    update_user_full_name,
    update_user_password_hash,
    get_user_profile_image,
    update_user_profile_image
)


# ==========================================
# 1. بارگذاری تنظیمات محیطی
# ==========================================

load_dotenv()

logger = setup_logging()

SESSION_SECRET_KEY = os.getenv("SESSION_SECRET_KEY")

if not SESSION_SECRET_KEY or len(SESSION_SECRET_KEY) < 32:
    raise RuntimeError(
        "SESSION_SECRET_KEY must contain at least 32 characters"
    )

FRONTEND_ORIGIN = os.getenv(
    "FRONTEND_ORIGIN",
    "http://127.0.0.1:5500"
).rstrip("/")

COOKIE_SECURE = (
    os.getenv("COOKIE_SECURE", "false").lower() == "true"
)

# محدودکننده درخواست‌ها در حافظه
RATE_LIMIT_BUCKETS = {}


def check_rate_limit(key, limit, window_seconds):

    now = time.monotonic()

    timestamps = [
        timestamp
        for timestamp in RATE_LIMIT_BUCKETS.get(key, [])
        if now - timestamp < window_seconds
    ]

    if len(timestamps) >= limit:

        RATE_LIMIT_BUCKETS[key] = timestamps

        return True

    timestamps.append(now)

    RATE_LIMIT_BUCKETS[key] = timestamps

    # پاک‌سازی دوره‌ای کلیدهای قدیمی
    if len(RATE_LIMIT_BUCKETS) > 10000:

        for bucket_key, bucket_values in list(
            RATE_LIMIT_BUCKETS.items()
        ):

            recent_values = [
                timestamp
                for timestamp in bucket_values
                if now - timestamp < 3600
            ]

            if recent_values:
                RATE_LIMIT_BUCKETS[bucket_key] = recent_values
            else:
                RATE_LIMIT_BUCKETS.pop(bucket_key, None)

    return False


def get_client_ip(request):

    if request.client is None:
        return "unknown"

    return request.client.host



# ==========================================
# تنظیمات ارسال فایل و تصویر
# ==========================================

UPLOAD_DIR = Path(__file__).resolve().parent / "uploads"

UPLOAD_DIR.mkdir(
    parents=True,
    exist_ok=True
)

PROFILE_IMAGE_DIR = UPLOAD_DIR / "profile_images"
PROFILE_IMAGE_DIR.mkdir(parents=True, exist_ok=True)


def safe_remove_file(file_path, context):

    if file_path is None:
        return False

    try:
        Path(file_path).unlink(missing_ok=True)
        return True

    except OSError as error:
        logger.exception(
            "File cleanup failed (%s)",
            context
        )
        return False

MAX_PROFILE_IMAGE_SIZE = 5 * 1024 * 1024
MAX_PROFILE_IMAGE_PIXELS = 20_000_000

# حداکثر حجم هر فایل: 10 مگابایت
MAX_FILE_SIZE = 60 * 1024 * 1024

# انواع فایل‌های مجاز
ALLOWED_MIME_TYPES = {
    "image/jpeg",
    "image/png",
    "image/webp",
    "application/pdf",
    "text/plain",
    "audio/webm",
    "audio/ogg",
    "audio/mpeg"
}


# ==========================================
# 2. حذف خودکار پیام‌های منقضی‌شده
# ==========================================

async def auto_delete_messages():

    while True:

        try:

            deleted_count, stored_names = await asyncio.to_thread(
                delete_expired_messages_with_attachments
            )

            jobs = await asyncio.to_thread(
                get_attachment_cleanup_jobs,
                100
            )

            deleted_files = 0
            failed_files = 0

            upload_root = UPLOAD_DIR.resolve()

            for job_id, stored_name in jobs:

                try:

                    if (
                        not stored_name
                        or Path(stored_name).name != stored_name
                    ):
                        raise ValueError("Invalid stored filename")

                    candidate = UPLOAD_DIR / stored_name

                    # جلوگیری از حذف Symlink
                    if candidate.is_symlink():
                        raise ValueError("Symlink file rejected")

                    file_path = candidate.resolve()

                    # فایل فقط باید داخل uploads باشد
                    if file_path.parent != upload_root:
                        raise ValueError("Unsafe file path")

                    # فایل مفقود، Job آن قابل پاک شدن است
                    if not file_path.exists():

                        await asyncio.to_thread(
                            delete_attachment_cleanup_job,
                            job_id
                        )

                        continue

                    if not file_path.is_file():
                        raise ValueError("Target is not a regular file")

                    # حذف فیزیکی فایل
                    await asyncio.to_thread(
                        file_path.unlink
                    )

                    # حذف Job پس از موفقیت
                    await asyncio.to_thread(
                        delete_attachment_cleanup_job,
                        job_id
                    )

                    deleted_files += 1

                except Exception as error:

                    failed_files += 1

                    try:

                        await asyncio.to_thread(
                            update_attachment_cleanup_job_error,
                            job_id,
                            error
                        )

                    except Exception as db_error:

                        logger.exception(
                            "Failed to update attachment cleanup job status"
                        )

                    logger.exception(
                        "Attachment cleanup failed (job_id=%s)",
                        job_id
                    )

            if deleted_count > 0 or deleted_files > 0:

                print(
                    f"{deleted_count} پیام منقضی، "
                    f"{deleted_files} فایل فیزیکی حذف شد؛ "
                    f"{failed_files} خطای حذف."
                )

        except Exception as error:

            logger.exception(
                "Automatic message cleanup task failed"
            )

        await asyncio.sleep(30)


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
        FRONTEND_ORIGIN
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

    https_only=COOKIE_SECURE
)


# ==========================================
# ==========================================
# کنترل Origin درخواست‌های HTTP
# ==========================================

@app.middleware("http")
async def validate_request_origin(request: Request, call_next):

    unsafe_methods = {
        "POST",
        "PUT",
        "PATCH",
        "DELETE"
    }

    if request.method in unsafe_methods:

        origin = request.headers.get("origin")

        if (
            origin
            and origin.rstrip("/") != FRONTEND_ORIGIN
        ):

            return JSONResponse(
                status_code=403,
                content={
                    "detail": "Origin درخواست مجاز نیست."
                }
            )

    return await call_next(request)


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


# مدل تغییر نام نمایشی پروفایل

class UpdateProfileData(BaseModel):

    full_name: str = Field(
        min_length=2,
        max_length=100
    )


# مدل اطلاعات تغییر رمز عبور
class ChangePasswordData(BaseModel):

    current_password: str = Field(
        min_length=8,
        max_length=128
    )

    new_password: str = Field(
        min_length=8,
        max_length=128
    )


# ==========================================
# 9. ثبت‌نام کاربر
# ==========================================

@app.post("/register")
async def register(
    data: RegisterData,
    request: Request
):

    client_ip = get_client_ip(request)

    if check_rate_limit(
        f"register:{client_ip}",
        5,
        3600
    ):

        raise HTTPException(
            status_code=429,
            detail="تعداد درخواست‌های ثبت‌نام بیش از حد مجاز است."
        )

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

    client_ip = get_client_ip(request)

    if check_rate_limit(
        f"login:{client_ip}",
        10,
        300
    ):

        raise HTTPException(
            status_code=429,
            detail="تعداد تلاش‌های ورود بیش از حد مجاز است."
        )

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
        "full_name": user["full_name"],
        "profile_image_url": (
            f"/profile/image/{user['id']}"
            if user.get("profile_image")
            else None
        )
    }


# ==========================================
# 11. دریافت اطلاعات کاربر واردشده
# ==========================================

@app.get("/me")
async def get_current_user(request: Request):

    user_id = request.session.get("user_id")
    username = request.session.get("username")

    if (
        not isinstance(user_id, int)
        or isinstance(user_id, bool)
        or not isinstance(username, str)
        or not username
    ):

        request.session.clear()

        raise HTTPException(
            status_code=401,
            detail="نشست کاربری معتبر نیست."
        )

    user = await asyncio.to_thread(
        get_user_by_username,
        username
    )

    if user is None or user["id"] != user_id:

        request.session.clear()

        raise HTTPException(
            status_code=401,
            detail="حساب کاربری معتبر نیست."
        )

    request.session["username"] = user["username"]
    request.session["full_name"] = user["full_name"]

    return {
        "user_id": user["id"],
        "username": user["username"],
        "full_name": user["full_name"],
        "profile_image_url": (
            f"/profile/image/{user['id']}"
            if user.get("profile_image")
            else None
        )
    }


# ==========================================


# ==========================================
# بارگذاری و دریافت تصویر پروفایل
# ==========================================

@app.post("/profile/image")
async def upload_profile_image(
    request: Request,
    upload: UploadFile = File(...)
):

    temp_path = None
    processed_path = None
    final_path = None
    saved_to_database = False

    try:

        user_id = request.session.get("user_id")
        username = request.session.get("username")

        if (
            not isinstance(user_id, int)
            or isinstance(user_id, bool)
            or not isinstance(username, str)
            or not username
        ):

            request.session.clear()

            raise HTTPException(
                status_code=401,
                detail="ابتدا وارد حساب کاربری شوید."
            )

        user = await asyncio.to_thread(
            get_user_by_username,
            username
        )

        if user is None or user["id"] != user_id:

            request.session.clear()

            raise HTTPException(
                status_code=401,
                detail="نشست کاربر معتبر نیست."
            )

        client_ip = get_client_ip(request)

        if check_rate_limit(
            f"profile-image:{user_id}:{client_ip}",
            5,
            900
        ):

            raise HTTPException(
                status_code=429,
                detail="تعداد بارگذاری‌ها بیش از حد مجاز است."
            )

        file_id = uuid.uuid4().hex

        temp_path = PROFILE_IMAGE_DIR / (file_id + ".upload")
        processed_path = PROFILE_IMAGE_DIR / (file_id + ".tmp")
        final_path = PROFILE_IMAGE_DIR / (file_id + ".jpg")

        file_size = 0

        with temp_path.open("wb") as destination:

            while True:

                chunk = await upload.read(1024 * 1024)

                if not chunk:
                    break

                file_size += len(chunk)

                if file_size > MAX_PROFILE_IMAGE_SIZE:

                    raise HTTPException(
                        status_code=413,
                        detail="حجم تصویر نباید بیشتر از ۵ مگابایت باشد."
                    )

                destination.write(chunk)

        if file_size == 0:

            raise HTTPException(
                status_code=400,
                detail="فایل انتخاب‌شده خالی است."
            )

        # بررسی واقعی فرمت تصویر
        with Image.open(temp_path) as image:

            if image.format not in {"JPEG", "PNG", "WEBP"}:

                raise HTTPException(
                    status_code=400,
                    detail="فقط تصاویر JPEG، PNG و WebP مجاز هستند."
                )

            if (
                image.width <= 0
                or image.height <= 0
                or image.width * image.height > MAX_PROFILE_IMAGE_PIXELS
            ):

                raise HTTPException(
                    status_code=400,
                    detail="ابعاد تصویر بیش از حد مجاز است."
                )

            image.verify()

        # باز کردن مجدد تصویر و پردازش آن
        with Image.open(temp_path) as image:

            image = ImageOps.exif_transpose(image)

            image.thumbnail(
                (512, 512),
                Image.Resampling.LANCZOS
            )

            if image.mode in ("RGBA", "LA"):

                rgba_image = image.convert("RGBA")

                background = Image.new(
                    "RGB",
                    rgba_image.size,
                    (255, 255, 255)
                )

                background.paste(
                    rgba_image,
                    mask=rgba_image.getchannel("A")
                )

                image = background

            else:

                image = image.convert("RGB")

            image.save(
                processed_path,
                format="JPEG",
                quality=88,
                optimize=True
            )

        # انتقال فایل پردازش‌شده به مسیر نهایی
        os.replace(processed_path, final_path)

        old_image = await asyncio.to_thread(
            get_user_profile_image,
            user_id
        )

        updated = await asyncio.to_thread(
            update_user_profile_image,
            user_id,
            final_path.name
        )

        if not updated:

            raise HTTPException(
                status_code=500,
                detail="ثبت تصویر پروفایل در دیتابیس ناموفق بود."
            )

        saved_to_database = True

        # حذف تصویر قبلی پس از ثبت موفق تصویر جدید
        if old_image:

            old_path = (
                PROFILE_IMAGE_DIR / Path(old_image).name
            ).resolve()

            if old_path.parent == PROFILE_IMAGE_DIR.resolve():

                if old_path != final_path:
                    safe_remove_file(
                        old_path,
                        "تصویر پروفایل قبلی"
                    )

        return {
            "success": True,
            "profile_image_url": f"/profile/image/{user_id}",
            "message": "تصویر پروفایل با موفقیت ذخیره شد."
        }

    except HTTPException:

        safe_remove_file(
            temp_path,
            "فایل موقت تصویر پروفایل"
        )

        safe_remove_file(
            processed_path,
            "تصویر پردازش‌شده پروفایل"
        )

        if not saved_to_database:
            safe_remove_file(
                final_path,
                "تصویر نهایی ثبت‌نشده پروفایل"
            )

        raise

    except (
        UnidentifiedImageError,
        OSError,
        Image.DecompressionBombError,
        ValueError
    ) as error:

        safe_remove_file(
            temp_path,
            "فایل موقت تصویر پروفایل"
        )

        safe_remove_file(
            processed_path,
            "تصویر پردازش‌شده پروفایل"
        )

        if not saved_to_database:
            safe_remove_file(
                final_path,
                "تصویر نهایی ثبت‌نشده پروفایل"
            )

        logger.warning(
            "Profile image processing rejected: %s",
            type(error).__name__
        )

        raise HTTPException(
            status_code=400,
            detail="فایل انتخاب‌شده تصویر معتبر یا قابل پردازش نیست."
        )

    except Exception as error:

        safe_remove_file(
            temp_path,
            "فایل موقت تصویر پروفایل"
        )

        safe_remove_file(
            processed_path,
            "تصویر پردازش‌شده پروفایل"
        )

        if not saved_to_database:
            safe_remove_file(
                final_path,
                "تصویر نهایی ثبت‌نشده پروفایل"
            )

        logger.exception(
            "Unexpected profile image upload failure"
        )

        raise HTTPException(
            status_code=500,
            detail="در ذخیره تصویر پروفایل خطایی رخ داد."
        )

    finally:

        await upload.close()


@app.get("/profile/image/{target_user_id}")
async def get_profile_image(
    target_user_id: int,
    request: Request
):

    user_id = request.session.get("user_id")
    username = request.session.get("username")

    if (
        not isinstance(user_id, int)
        or isinstance(user_id, bool)
        or not isinstance(username, str)
        or not username
    ):

        raise HTTPException(
            status_code=401,
            detail="برای مشاهده تصویر باید وارد حساب کاربری شوید."
        )

    current_user = await asyncio.to_thread(
        get_user_by_username,
        username
    )

    if current_user is None or current_user["id"] != user_id:

        request.session.clear()

        raise HTTPException(
            status_code=401,
            detail="نشست کاربر معتبر نیست."
        )

    image_name = await asyncio.to_thread(
        get_user_profile_image,
        target_user_id
    )

    if not image_name:

        raise HTTPException(
            status_code=404,
            detail="تصویر پروفایل پیدا نشد."
        )

    image_path = (
        PROFILE_IMAGE_DIR / Path(image_name).name
    ).resolve()

    if image_path.parent != PROFILE_IMAGE_DIR.resolve():

        raise HTTPException(
            status_code=400,
            detail="مسیر تصویر معتبر نیست."
        )

    if not image_path.is_file():

        raise HTTPException(
            status_code=404,
            detail="فایل تصویر پیدا نشد."
        )

    return FileResponse(
        image_path,
        media_type="image/jpeg",
        headers={
            "Cache-Control": "no-cache"
        }
    )


# تغییر نام نمایشی پروفایل
# ==========================================

@app.put("/profile")
async def update_profile(
    data: UpdateProfileData,
    request: Request
):

    user_id = request.session.get("user_id")
    username = request.session.get("username")

    if (
        not isinstance(user_id, int)
        or isinstance(user_id, bool)
        or not isinstance(username, str)
        or not username
    ):

        request.session.clear()

        raise HTTPException(
            status_code=401,
            detail="برای تغییر پروفایل ابتدا وارد حساب کاربری شوید."
        )

    full_name = data.full_name.strip()

    if len(full_name) < 2:

        raise HTTPException(
            status_code=400,
            detail="نام نمایشی باید حداقل دو نویسه داشته باشد."
        )

    user = await asyncio.to_thread(
        get_user_by_username,
        username
    )

    if user is None or user["id"] != user_id:

        request.session.clear()

        raise HTTPException(
            status_code=401,
            detail="حساب کاربری معتبر نیست."
        )

    updated = await asyncio.to_thread(
        update_user_full_name,
        user_id,
        full_name
    )

    if not updated:

        raise HTTPException(
            status_code=500,
            detail="ذخیره نام نمایشی انجام نشد."
        )

    request.session["full_name"] = full_name

    return {
        "message": "نام نمایشی با موفقیت تغییر کرد.",
        "user_id": user_id,
        "username": user["username"],
        "full_name": full_name
    }


# ==========================================
# ==========================================
# تغییر رمز عبور پروفایل
# ==========================================

@app.put("/profile/password")
async def change_profile_password(
    data: ChangePasswordData,
    request: Request
):

    user_id = request.session.get("user_id")
    username = request.session.get("username")

    # بررسی اعتبار نشست کاربر

    if (
        not isinstance(user_id, int)
        or isinstance(user_id, bool)
        or not isinstance(username, str)
        or not username
    ):

        request.session.clear()

        raise HTTPException(
            status_code=401,
            detail="برای تغییر رمز ابتدا وارد حساب کاربری شوید."
        )

    # محدودیت تلاش برای تغییر رمز

    client_ip = get_client_ip(request)

    if check_rate_limit(
        f"change-password:{user_id}:{client_ip}",
        5,
        900
    ):

        raise HTTPException(
            status_code=429,
            detail="تعداد تلاش‌ها بیش از حد مجاز است. کمی بعد دوباره تلاش کنید."
        )

    # دریافت اطلاعات کاربر از دیتابیس

    user = await asyncio.to_thread(
        get_user_by_username,
        username
    )

    if user is None or user["id"] != user_id:

        request.session.clear()

        raise HTTPException(
            status_code=401,
            detail="حساب کاربری معتبر نیست."
        )

    # بررسی رمز فعلی

    password_is_valid = await asyncio.to_thread(
        verify_password,
        data.current_password,
        user["password_hash"]
    )

    if not password_is_valid:

        raise HTTPException(
            status_code=400,
            detail="رمز عبور فعلی اشتباه است."
        )

    # جلوگیری از انتخاب مجدد رمز فعلی

    same_password = await asyncio.to_thread(
        verify_password,
        data.new_password,
        user["password_hash"]
    )

    if same_password:

        raise HTTPException(
            status_code=400,
            detail="رمز جدید باید با رمز فعلی متفاوت باشد."
        )

    # هش کردن رمز جدید

    new_password_hash = await asyncio.to_thread(
        hash_password,
        data.new_password
    )

    # ذخیره هش جدید در دیتابیس

    updated = await asyncio.to_thread(
        update_user_password_hash,
        user_id,
        new_password_hash
    )

    if not updated:

        raise HTTPException(
            status_code=500,
            detail="ذخیره رمز جدید انجام نشد."
        )

    return {
        "message": "رمز عبور با موفقیت تغییر کرد."
    }


# APIهای مدیریت اعلان‌ها
# ==========================================

async def get_authenticated_notification_user(request: Request):

    user_id = request.session.get("user_id")
    username = request.session.get("username")

    if (
        not isinstance(user_id, int)
        or isinstance(user_id, bool)
        or not isinstance(username, str)
        or not username
    ):

        request.session.clear()

        raise HTTPException(
            status_code=401,
            detail="نشست کاربری معتبر نیست."
        )

    user = await asyncio.to_thread(
        get_user_by_username,
        username
    )

    if user is None or user["id"] != user_id:

        request.session.clear()

        raise HTTPException(
            status_code=401,
            detail="حساب کاربری معتبر نیست."
        )

    return user


@app.get("/notifications")
async def list_notifications(
    request: Request,
    limit: int = 50,
    offset: int = 0,
    unread_only: bool = False
):

    user = await get_authenticated_notification_user(request)

    limit = max(1, min(limit, 100))
    offset = max(0, offset)

    notifications = await asyncio.to_thread(
        get_user_notifications,
        user["id"],
        limit,
        offset,
        unread_only
    )

    unread_count = await asyncio.to_thread(
        get_unread_notification_count,
        user["id"]
    )

    return {
        "notifications": notifications,
        "unread_count": unread_count,
        "limit": limit,
        "offset": offset
    }


@app.post("/notifications/read-all")
async def read_all_notifications(request: Request):

    user = await get_authenticated_notification_user(request)

    marked_count = await asyncio.to_thread(
        mark_all_notifications_read,
        user["id"]
    )

    unread_count = await asyncio.to_thread(
        get_unread_notification_count,
        user["id"]
    )

    await send_to_user(
        user["username"],
        {
            "type": "notifications_read_all",
            "marked_count": marked_count,
            "unread_count": unread_count
        }
    )

    return {
        "success": True,
        "marked_count": marked_count,
        "unread_count": unread_count
    }


@app.post("/notifications/{notification_id}/read")
async def read_one_notification(
    notification_id: int,
    request: Request
):

    user = await get_authenticated_notification_user(request)

    if notification_id <= 0:

        raise HTTPException(
            status_code=400,
            detail="شناسه اعلان معتبر نیست."
        )

    marked = await asyncio.to_thread(
        mark_notification_read,
        notification_id,
        user["id"]
    )

    unread_count = await asyncio.to_thread(
        get_unread_notification_count,
        user["id"]
    )

    await send_to_user(
        user["username"],
        {
            "type": "notification_read",
            "notification_id": notification_id,
            "marked_count": 1 if marked else 0,
            "unread_count": unread_count
        }
    )

    return {
        "success": True,
        "marked_read": marked,
        "unread_count": unread_count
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

# ==========================================
# API آپلود فایل و تصویر
# ==========================================


# ==========================================
# API ساخت گروه
# ==========================================

@app.post("/groups")
async def create_group_api(
    data: dict,
    request: Request
):

    user_id = request.session.get("user_id")
    username = request.session.get("username")

    if not user_id or not username:
        raise HTTPException(
            status_code=401,
            detail="ابتدا وارد حساب کاربری شوید."
        )

    user = await asyncio.to_thread(
        get_user_by_username,
        username
    )

    if user is None or user["id"] != user_id:
        raise HTTPException(
            status_code=401,
            detail="نشست کاربر معتبر نیست."
        )

    title = data.get("title")
    usernames = data.get("usernames")

    if not isinstance(title, str) or not title.strip():
        raise HTTPException(
            status_code=400,
            detail="نام گروه الزامی است."
        )

    title = title.strip()

    if len(title) > 100:
        raise HTTPException(
            status_code=400,
            detail="نام گروه حداکثر ۱۰۰ کاراکتر باشد."
        )

    if (
        not isinstance(usernames, list)
        or len(usernames) > 30
        or not all(isinstance(name, str) for name in usernames)
    ):
        raise HTTPException(
            status_code=400,
            detail="فهرست اعضای گروه معتبر نیست."
        )

    member_ids = []

    for member_username in usernames:

        member_username = member_username.strip()

        if not member_username:
            continue

        member_id = await asyncio.to_thread(
            get_user_id,
            member_username
        )

        if member_id is None:
            raise HTTPException(
                status_code=404,
                detail=f"کاربر {member_username} پیدا نشد."
            )

        member_ids.append(member_id)

    try:

        conversation_id = await asyncio.to_thread(
            create_group_conversation,
            user_id,
            title,
            member_ids
        )

    except Exception as error:

        print("Group creation error:", error)

        raise HTTPException(
            status_code=500,
            detail="ساخت گروه با خطا مواجه شد."
        )

    return {
        "conversation_id": conversation_id,
        "title": title,
        "message": "گروه با موفقیت ساخته شد."
    }


# ==========================================
# API افزودن عضو به گروه
# ==========================================

@app.post("/groups/{conversation_id}/members")
async def add_group_members_api(
    conversation_id: int,
    data: dict,
    request: Request
):

    user_id = request.session.get("user_id")
    username = request.session.get("username")

    if not user_id or not username:
        raise HTTPException(
            status_code=401,
            detail="ابتدا وارد حساب کاربری شوید."
        )

    user = await asyncio.to_thread(
        get_user_by_username,
        username
    )

    if user is None or user["id"] != user_id:
        raise HTTPException(
            status_code=401,
            detail="نشست کاربر معتبر نیست."
        )

    usernames = data.get("usernames")

    if (
        not isinstance(usernames, list)
        or not all(isinstance(name, str) for name in usernames)
        or len(usernames) > 30
    ):
        raise HTTPException(
            status_code=400,
            detail="فهرست کاربران معتبر نیست."
        )

    member_ids = []

    for member_username in usernames:

        member_username = member_username.strip()

        if not member_username:
            continue

        member_id = await asyncio.to_thread(
            get_user_id,
            member_username
        )

        if member_id is None:
            raise HTTPException(
                status_code=404,
                detail=f"کاربر {member_username} پیدا نشد."
            )

        member_ids.append(member_id)

    try:

        result = await asyncio.to_thread(
            add_group_members,
            conversation_id,
            user_id,
            member_ids
        )

    except Exception as error:

        print("Add group member error:", error)

        raise HTTPException(
            status_code=500,
            detail="افزودن اعضا با خطا مواجه شد."
        )

    if not result:
        raise HTTPException(
            status_code=403,
            detail="فقط سازنده گروه اجازه افزودن عضو دارد."
        )

    return {
        "message": "اعضای جدید با موفقیت اضافه شدند.",
        "conversation_id": conversation_id
    }


@app.post("/upload/{conversation_id}")
async def upload_attachment(
    conversation_id: int,
    request: Request,
    upload: UploadFile = File(...),
    reply_to_message_id: int | None = Form(None)
):

    temp_path = None
    stored_path = None
    database_saved = False

    try:

        # دریافت اطلاعات نشست
        session = request.session

        user_id = session.get("user_id")
        username = session.get("username")

        if not user_id or not username:
            raise HTTPException(
                status_code=401,
                detail="ابتدا وارد حساب کاربری شوید."
            )

        # تأیید هویت واقعی کاربر
        user = await asyncio.to_thread(
            get_user_by_username,
            username
        )

        if user is None or user["id"] != user_id:
            raise HTTPException(
                status_code=401,
                detail="نشست کاربر معتبر نیست."
            )

        # بررسی عضویت در گفت‌وگو
        is_member = await asyncio.to_thread(
            is_conversation_member,
            user_id,
            conversation_id
        )

        if not is_member:
            raise HTTPException(
                status_code=403,
                detail="شما عضو این گفت‌وگو نیستید."
            )

        # اعتبارسنجی شناسه پیام مرجع
        if reply_to_message_id is not None and reply_to_message_id <= 0:
            raise HTTPException(
                status_code=400,
                detail="شناسه پیام مرجع معتبر نیست."
            )

        # بررسی نام فایل
        original_name = (
            upload.filename or ""
        ).replace("\\", "/").split("/")[-1]

        original_name = "".join(
            char for char in original_name
            if ord(char) >= 32
        ).strip()

        if not original_name or len(original_name) > 255:
            raise HTTPException(
                status_code=400,
                detail="نام فایل معتبر نیست."
            )

        # تعیین نوع فایل بر اساس پسوند
        extension = Path(original_name).suffix.lower()

        extension_to_mime = {
            ".jpg": "image/jpeg",
            ".jpeg": "image/jpeg",
            ".png": "image/png",
            ".webp": "image/webp",
            ".pdf": "application/pdf",
            ".txt": "text/plain",
            ".webm": "audio/webm",
            ".ogg": "audio/ogg",
            ".mp3": "audio/mpeg"
        }

        expected_mime = extension_to_mime.get(extension)

        actual_mime = (
            upload.content_type or ""
        ).split(";")[0].strip().lower()

        if (
            expected_mime is None
            or expected_mime not in ALLOWED_MIME_TYPES
            or actual_mime != expected_mime
        ):
            raise HTTPException(
                status_code=400,
                detail="نوع فایل یا پسوند آن مجاز نیست."
            )

        # محدودیت تعداد آپلود فایل
        client_ip = get_client_ip(request)

        if check_rate_limit(
            f"attachment-upload:{user_id}:{client_ip}",
            5,
            900
        ):
            raise HTTPException(
                status_code=429,
                detail="تعداد آپلود فایل بیش از حد مجاز است. ۱۵ دقیقه بعد دوباره تلاش کنید."
            )

        # ایجاد نام تصادفی برای ذخیره فایل
        stored_name = uuid.uuid4().hex + extension

        temp_path = UPLOAD_DIR / (
            stored_name + ".part"
        )

        stored_path = UPLOAD_DIR / stored_name

        # ذخیره قطعه‌ای و کنترل حجم فایل
        file_size = 0
        file_header = b""

        with temp_path.open("wb") as destination:

            while True:

                chunk = await upload.read(1024 * 1024)

                if not chunk:
                    break

                file_size += len(chunk)

                if file_size > MAX_FILE_SIZE:
                    raise HTTPException(
                        status_code=413,
                        detail="حجم فایل بیشتر از ۶۰ مگابایت است."
                    )

                if len(file_header) < 12:
                    needed = 12 - len(file_header)
                    file_header += chunk[:needed]

                destination.write(chunk)

        if file_size == 0:
            raise HTTPException(
                status_code=400,
                detail="فایل خالی است."
            )

        # بررسی امضای واقعی فایل
        valid_signature = False

        if expected_mime == "image/jpeg":
            valid_signature = file_header.startswith(
                b"\xff\xd8\xff"
            )

        elif expected_mime == "image/png":
            valid_signature = file_header.startswith(
                b"\x89PNG\r\n\x1a\n"
            )

        elif expected_mime == "image/webp":
            valid_signature = (
                file_header[:4] == b"RIFF"
                and file_header[8:12] == b"WEBP"
            )

        elif expected_mime == "application/pdf":
            valid_signature = file_header.startswith(
                b"%PDF-"
            )

        elif expected_mime == "text/plain":
            try:
                file_content = temp_path.read_bytes()
                file_content.decode("utf-8-sig")
                valid_signature = b"\x00" not in file_content
            except UnicodeDecodeError:
                valid_signature = False

        elif expected_mime == "audio/webm":
            valid_signature = file_header.startswith(
                b"\x1a\x45\xdf\xa3"
            )

        elif expected_mime == "audio/ogg":
            valid_signature = file_header.startswith(b"OggS")

        elif expected_mime == "audio/mpeg":
            valid_signature = (
                file_header.startswith(b"ID3")
                or (
                    len(file_header) >= 2
                    and file_header[0] == 0xFF
                    and (file_header[1] & 0xE0) == 0xE0
                )
            )

        if not valid_signature:
            raise HTTPException(
                status_code=400,
                detail="محتوای واقعی فایل با نوع اعلام‌شده مطابقت ندارد."
            )

        is_voice_message = expected_mime in {
            "audio/webm",
            "audio/ogg",
            "audio/mpeg"
        }

        message_content = (
            "[voice_message]" if is_voice_message else "[attachment]"
        )

        notification_type = (
            "voice_message" if is_voice_message else "attachment"
        )

        notification_preview = (
            "پیام صوتی"
            if is_voice_message
            else f"فایل پیوست: {original_name}"
        )

        # انتقال فایل موقت به محل نهایی
        os.replace(
            temp_path,
            stored_path
        )

        # ثبت پیام و پیوست در یک تراکنش
        result = await asyncio.to_thread(
            save_message_with_attachment,
            user_id,
            conversation_id,
            message_content,
            original_name,
            stored_name,
            expected_mime,
            file_size,
            reply_to_message_id
        )

        database_saved = True

        message_id = result["message_id"]
        attachment_id = result["attachment_id"]

        # اطلاعات پیوست پس از ثبت موفق دیتابیس آماده می‌شود
        attachment_data = {
            "id": attachment_id,
            "original_name": original_name,
            "mime_type": expected_mime,
            "file_size": file_size
        }

        try:
            created_at = datetime.now().isoformat()

            reply_preview = await asyncio.to_thread(
                get_reply_preview,
                conversation_id,
                reply_to_message_id
            )

            # ساخت پیام برای ارسال زنده
            message_data = {
                "type": "new_message",
                "id": message_id,
                "sender_id": user_id,
                "username": username,
                "full_name": user["full_name"],
                "profile_image_url": (
                    f"/profile/image/{user_id}"
                    if user.get("profile_image")
                    else None
                ),
                "conversation_id": conversation_id,
                "content": message_content,
                "created_at": created_at,
                "attachments": [attachment_data],
                **reply_preview
            }

            # دریافت اعضای گفت‌وگو
            members = await asyncio.to_thread(
                get_conversation_members,
                conversation_id
            )

            # اطلاع‌رسانی به تمام اعضا
            for member in members:

                if member["user_id"] == user_id:

                    sender_data = message_data.copy()
                    sender_data["type"] = "message_sent"

                    await send_to_user(
                        member["username"],
                        sender_data
                    )

                else:

                    await send_to_user(
                        member["username"],
                        message_data
                    )

                    # ثبت و ارسال اعلان فایل پیوست

                    await create_and_send_notification(
                        member["username"],
                        member["user_id"],
                        user_id,
                        conversation_id,
                        message_id,
                        notification_type,
                        notification_preview,
                        username,
                        user["full_name"]
                    )

        except Exception as error:

            logger.exception(
                "Attachment was saved, but post-save notifications failed"
            )

        return {
            "success": True,
            "message_id": message_id,
            "attachment": attachment_data,
            "message": "فایل با موفقیت ارسال شد."
        }

    except HTTPException:

        safe_remove_file(
            temp_path,
            "فایل موقت پیوست"
        )

        if not database_saved:
            safe_remove_file(
                stored_path,
                "فایل پیوست ثبت‌نشده"
            )

        raise

    except Exception as error:

        safe_remove_file(
            temp_path,
            "فایل موقت پیوست"
        )

        if not database_saved:
            safe_remove_file(
                stored_path,
                "فایل پیوست ثبت‌نشده"
            )

        logger.exception(
            "Unexpected attachment upload failure"
        )

        raise HTTPException(
            status_code=500,
            detail="در ذخیره فایل خطایی رخ داد."
        )

    finally:

        await upload.close()





# ==========================================
# API دانلود فایل و تصویر
# ==========================================

@app.get("/attachments/{attachment_id}")
async def download_attachment(
    attachment_id: int,
    request: Request
):

    # بررسی نشست کاربر
    session = request.session

    user_id = session.get("user_id")
    username = session.get("username")

    if not user_id or not username:
        raise HTTPException(
            status_code=401,
            detail="ابتدا وارد حساب کاربری شوید."
        )

    # تأیید هویت کاربر
    user = await asyncio.to_thread(
        get_user_by_username,
        username
    )

    if user is None or user["id"] != user_id:
        raise HTTPException(
            status_code=401,
            detail="نشست کاربر معتبر نیست."
        )

    # دریافت اطلاعات پیوست و پیام مربوط به آن
    attachment = await asyncio.to_thread(
        get_attachment_for_download,
        attachment_id
    )

    if attachment is None:
        raise HTTPException(
            status_code=404,
            detail="فایل موردنظر پیدا نشد."
        )

    # بررسی عضویت کاربر در گفت‌وگو
    is_member = await asyncio.to_thread(
        is_conversation_member,
        user_id,
        attachment["conversation_id"]
    )

    if not is_member:
        raise HTTPException(
            status_code=404,
            detail="فایل موردنظر پیدا نشد."
        )

    # جلوگیری از دانلود پیام حذف‌شده یا منقضی‌شده
    if not attachment["is_available"]:
        raise HTTPException(
            status_code=410,
            detail="این فایل دیگر در دسترس نیست."
        )

    # بررسی نام داخلی فایل و جلوگیری از Path Traversal
    stored_name = attachment["stored_name"]

    if (
        not stored_name
        or Path(stored_name).name != stored_name
    ):
        raise HTTPException(
            status_code=404,
            detail="مسیر فایل معتبر نیست."
        )

    candidate_path = UPLOAD_DIR / stored_name

    # جلوگیری از دسترسی از طریق فایل‌های Symbolic Link
    if candidate_path.is_symlink():
        raise HTTPException(
            status_code=404,
            detail="فایل موردنظر پیدا نشد."
        )

    file_path = candidate_path.resolve()

    if file_path.parent != UPLOAD_DIR.resolve():
        raise HTTPException(
            status_code=404,
            detail="مسیر فایل معتبر نیست."
        )

    if not file_path.is_file():
        raise HTTPException(
            status_code=404,
            detail="فایل روی سرور وجود ندارد."
        )

    # ارسال فایل با نام اصلی برای کاربر
    return FileResponse(
        path=file_path,
        media_type=attachment["mime_type"],
        filename=attachment["original_name"],
        headers={
            "Cache-Control": "private, no-store"
        },
        content_disposition_type=(
            "inline"
            if attachment["mime_type"] in {
                "audio/webm",
                "audio/ogg",
                "audio/mpeg"
            }
            else "attachment"
        )
    )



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
            RuntimeError,
            OSError
        ):

            # حذف اتصال خراب، فقط اگر هنوز همین اتصال ثبت شده باشد

            current_connections = connected_clients.get(username)

            if (
                current_connections is not None
                and current_connections.get(id(websocket)) is websocket
            ):

                current_connections.pop(
                    id(websocket),
                    None
                )

                print(
                    f"اتصال خراب {username} شناسایی و حذف شد."
                )

            continue

    return successful_sends



# ==========================================
# ارسال اعلان ذخیره‌شده به کاربر
# ==========================================

async def create_and_send_notification(
    recipient_username,
    recipient_id,
    sender_id,
    conversation_id,
    message_id,
    notification_type,
    message_preview,
    sender_username,
    sender_full_name
):

    try:

        # ثبت اعلان در دیتابیس

        notification_id = await asyncio.to_thread(
            create_notification,
            recipient_id,
            sender_id,
            conversation_id,
            message_id,
            notification_type,
            message_preview
        )

        # دریافت تعداد اعلان‌های خوانده‌نشده

        unread_count = await asyncio.to_thread(
            get_unread_notification_count,
            recipient_id
        )

        # آماده‌سازی رویداد اعلان

        notification_data = {

            "type": "new_notification",

            "notification_id": notification_id,

            "sender_id": sender_id,

            "sender_username": sender_username,

            "sender_full_name": sender_full_name,

            "conversation_id": conversation_id,

            "message_id": message_id,

            "notification_type": notification_type,

            "message_preview": str(message_preview)[:255],

            "created_at": datetime.now().isoformat(),

            "unread_count": unread_count

        }

        # ارسال به تمام اتصال‌های فعال گیرنده

        successful_sends = await send_to_user(
            recipient_username,
            notification_data
        )

        print(
            f"اعلان {notification_id} برای "
            f"{recipient_username} ثبت شد. "
            f"تعداد اعلان‌های خوانده‌نشده: {unread_count} "
            f"تعداد ارسال موفق: {successful_sends}"
        )

        return notification_id

    except Exception as error:

        # خطای اعلان نباید مانع ارسال پیام اصلی شود

        print(
            f"خطا در ایجاد یا ارسال اعلان برای "
            f"{recipient_username}:",
            error
        )

        return None


# ==========================================
# 16. ارسال فهرست کاربران آنلاین و آخرین بازدید
# ==========================================

async def send_online_users():

    # دریافت کاربران ثبت‌نام‌شده از دیتابیس

    all_users = await asyncio.to_thread(
        get_all_users
    )

    # دریافت نام کاربران متصل

    online_usernames = {
        username
        for username, connections in connected_clients.items()
        if connections
    }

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

            "profile_image_url": (
                f"/profile/image/{user['id']}"
                if user.get("profile_image")
                else None
            ),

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
    username,
    only_conversation_id=None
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

    if only_conversation_id is not None:

        conversations = [
            conversation
            for conversation in conversations
            if conversation["conversation_id"] == only_conversation_id
        ]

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

        if (
            conversation["conversation_type"] == "private"
            and conversation["other_user_id"] is not None
        ):

            receipts = await asyncio.to_thread(
                get_message_receipts,
                sent_message_ids,
                conversation["other_user_id"]
            )

        else:

            receipts = {}

        # دریافت گروهی پیوست‌های تمام پیام‌های تاریخچه

        message_ids = [
            message["id"]
            for message in history
        ]

        attachments_by_message = await asyncio.to_thread(
            get_attachments_for_messages,
            message_ids
        )

        # دریافت گروهی واکنش‌های تمام پیام‌های تاریخچه

        reactions_by_message = await asyncio.to_thread(
            get_message_reactions,
            message_ids
        )

        messages_data = []

        for message in history:

            # دریافت رسید مربوط به پیام

            receipt = receipts.get(
                message["id"],
                {}
            )

            # دریافت پیوست‌های پیام از اطلاعات گروهی

            attachments = attachments_by_message.get(
                message["id"],
                []
            )

            # آماده‌سازی اطلاعات مجاز پیوست‌ها برای مرورگر

            attachments_data = []

            for attachment in attachments:

                attachments_data.append({

                    "id": attachment["id"],

                    "original_name": attachment["original_name"],

                    "mime_type": attachment["mime_type"],

                    "file_size": attachment["file_size"]

                })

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

                "profile_image_url": (
                    f"/profile/image/{message['sender_id']}"
                    if message.get("profile_image")
                    else None
                ),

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

                "attachments": attachments_data,

                "reactions": reactions_by_message.get(
                    message["id"],
                    []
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

            "is_selected": only_conversation_id is not None,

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

        # جلوگیری از رسید برای پیام حذف‌شده

        if message_info.get("deleted_at") is not None:

            print(
                f"پیام {message_id} حذف شده است؛ "
                "رسید تحویل ثبت نمی‌شود."
            )

            return None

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

        # بررسی وجود پیام و حذف‌نشدن آن

        message_info = await asyncio.to_thread(
            get_message_sender_info,
            message_id
        )

        if message_info is None:

            return None

        if message_info.get("deleted_at") is not None:

            print(
                f"پیام {message_id} حذف شده است؛ "
                "رسید خواندن ثبت نمی‌شود."
            )

            return None

        if message_info["expires_at"] <= datetime.now():

            return None

        # ثبت زمان خواندن در دیتابیس

        is_read = await asyncio.to_thread(
            mark_message_read,
            message_id,
            user_id
        )

        if not is_read:

            return None

        # خوانده‌شده کردن اعلان مرتبط با پیام

        try:

            marked_notifications = await asyncio.to_thread(
                mark_notifications_read_by_message,
                message_id,
                user_id
            )

            unread_count = await asyncio.to_thread(
                get_unread_notification_count,
                user_id
            )

            # اطلاع‌رسانی به تمام اتصال‌های کاربر خواننده

            await send_to_user(
                username,
                {
                    "type": "notification_read",
                    "message_id": message_id,
                    "marked_count": marked_notifications,
                    "unread_count": unread_count
                }
            )

        except Exception as notification_error:

            print(
                f"خطا در به‌روزرسانی اعلان پیام "
                f"{message_id}: {notification_error}"
            )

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

    if not new_content or len(new_content) > 5000:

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

    origin = websocket.headers.get("origin")

    if (
        origin
        and origin.rstrip("/") != FRONTEND_ORIGIN
    ):

        await websocket.close(
            code=1008
        )

        return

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

        # ارسال تاریخچه اعلان‌های ذخیره‌شده کاربر

        try:

            notifications = await asyncio.to_thread(
                get_user_notifications,
                user_id,
                50,
                0,
                False
            )

            unread_count = await asyncio.to_thread(
                get_unread_notification_count,
                user_id
            )

            notifications_data = []

            for notification in notifications:

                notifications_data.append({

                    **notification,

                    "created_at": (
                        notification["created_at"].isoformat()
                        if notification.get("created_at")
                        else None
                    ),

                    "read_at": (
                        notification["read_at"].isoformat()
                        if notification.get("read_at")
                        else None
                    )

                })

            notification_history = {

                "type": "notification_history",

                "notifications": notifications_data,

                "unread_count": unread_count

            }

            await websocket.send_text(
                json.dumps(
                    notification_history,
                    ensure_ascii=False
                )
            )

            print(
                f"تاریخچه اعلان‌های {username} ارسال شد. "
                f"تعداد اعلان‌ها: {len(notifications_data)} "
                f"تعداد خوانده‌نشده: {unread_count}"
            )

        except Exception as notification_error:

            print(
                f"خطا در ارسال تاریخچه اعلان‌های {username}:",
                notification_error
            )

        # حلقه دریافت پیام‌ها

        while True:

            message = await websocket.receive_text()

            # محدودیت حجم پیام دریافتی
            if len(message.encode("utf-8")) > 65536:

                await websocket.close(
                    code=1009
                )

                break

            # محدودیت تعداد پیام‌ها
            client_ip = (
                websocket.client.host
                if websocket.client
                else "unknown"
            )

            if check_rate_limit(
                f"websocket:{username}:{client_ip}",
                120,
                10
            ):

                await websocket.close(
                    code=1008
                )

                break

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
            # بازکردن یک گفت‌وگوی مشخص
            # ==================================

            if data.get("type") == "open_conversation":

                requested_id = data.get("conversation_id")

                if (
                    not isinstance(requested_id, int)
                    or isinstance(requested_id, bool)
                    or requested_id <= 0
                ):
                    continue

                is_member = await asyncio.to_thread(
                    is_conversation_member,
                    user_id,
                    requested_id
                )

                if not is_member:

                    await websocket.send_text(
                        json.dumps({
                            "type": "app_error",
                            "message": "عضویت شما در این گفت‌وگو تأیید نشد."
                        }, ensure_ascii=False)
                    )

                    continue

                await send_message_history(
                    websocket,
                    username,
                    only_conversation_id=requested_id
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
            # ثبت یا جایگزینی واکنش پیام
            # ==================================

            if data.get("type") in (
                "add_reaction",
                "remove_reaction"
            ):

                event_type = data.get("type")

                message_id = data.get("message_id")

                if (
                    not isinstance(message_id, int)
                    or isinstance(message_id, bool)
                    or message_id <= 0
                ):

                    await websocket.send_text(json.dumps({
                        "type": "app_error",
                        "message": "شناسه پیام برای واکنش معتبر نیست."
                    }, ensure_ascii=False))

                    continue

                # محدودیت اختصاصی رویدادهای واکنش

                if check_rate_limit(
                    f"reaction:{user_id}",
                    30,
                    10
                ):

                    await websocket.send_text(json.dumps({
                        "type": "app_error",
                        "message": "تعداد درخواست‌های واکنش بیش از حد مجاز است."
                    }, ensure_ascii=False))

                    continue

                try:

                    if event_type == "add_reaction":

                        reaction = data.get("reaction")

                        if not isinstance(reaction, str):

                            raise ValueError(
                                "نوع واکنش معتبر نیست."
                            )

                        result = await asyncio.to_thread(
                            set_message_reaction,
                            message_id,
                            user_id,
                            reaction
                        )

                        action = result["action"]

                        reaction_value = result["reaction"]

                    else:

                        result = await asyncio.to_thread(
                            remove_message_reaction,
                            message_id,
                            user_id
                        )

                        action = (
                            "removed"
                            if result["removed"]
                            else "unchanged"
                        )

                        reaction_value = None

                    conversation_id = result["conversation_id"]

                    # آماده‌سازی وضعیت جدید واکنش

                    reaction_data = {

                        "type": "reaction_updated",

                        "message_id": message_id,

                        "conversation_id": conversation_id,

                        "user_id": user_id,

                        "username": username,

                        "action": action,

                        "reaction": reaction_value,

                        "reactions": result["reactions"]

                    }

                    # دریافت اعضای گفت‌وگو

                    members = await asyncio.to_thread(
                        get_conversation_members,
                        conversation_id
                    )

                    # ارسال به تمام اعضا و تمام اتصال‌های فعال آن‌ها
                    # تب مبدأ جداگانه به‌روزرسانی می‌شود.

                    for member in members:

                        await send_to_user(
                            member["username"],
                            reaction_data,
                            exclude_websocket=websocket
                        )

                    # ارسال دقیقاً یک رویداد به تب مبدأ

                    await websocket.send_text(
                        json.dumps(
                            reaction_data,
                            ensure_ascii=False
                        )
                    )

                    print(
                        f"Reaction {action}: "
                        f"message={message_id}, "
                        f"user={username}, "
                        f"conversation={conversation_id}"
                    )

                except ValueError as exc:

                    await websocket.send_text(json.dumps({
                        "type": "app_error",
                        "message": str(exc)
                    }, ensure_ascii=False))

                except Exception as exc:

                    print(
                        "Reaction handler error:",
                        exc
                    )

                    await websocket.send_text(json.dumps({
                        "type": "app_error",
                        "message": "در ثبت یا حذف واکنش خطایی رخ داد."
                    }, ensure_ascii=False))

                continue

            # ==================================
            # دریافت پیام گروهی
            # ==================================

            if data.get("type") == "group_message":

                conversation_id = data.get("conversation_id")
                message_text = data.get("message")
                client_message_id = data.get("client_message_id")

                try:
                    client_message_id = str(
                        uuid.UUID(client_message_id)
                    )
                except (ValueError, TypeError, AttributeError):
                    await websocket.send_text(json.dumps({
                        "type": "app_error",
                        "message": "شناسه یکتای پیام معتبر نیست."
                    }, ensure_ascii=False))
                    continue

                if (
                    not isinstance(conversation_id, int)
                    or isinstance(conversation_id, bool)
                    or conversation_id <= 0
                    or not isinstance(message_text, str)
                ):

                    await websocket.send_text(
                        json.dumps({
                            "type": "app_error",
                            "message": "اطلاعات پیام گروهی معتبر نیست.",
                            "client_message_id": client_message_id
                        }, ensure_ascii=False)
                    )

                    continue

                message_text = message_text.strip()

                if not message_text or len(message_text) > 5000:

                    await websocket.send_text(
                        json.dumps({
                            "type": "app_error",
                            "message": "متن پیام خالی یا بیش از حد طولانی است.",
                            "client_message_id": client_message_id
                        }, ensure_ascii=False)
                    )

                    continue

                conversation_info = await asyncio.to_thread(
                    get_conversation_info,
                    conversation_id
                )

                if (
                    conversation_info is None
                    or conversation_info["conversation_type"] != "group"
                ):

                    await websocket.send_text(
                        json.dumps({
                            "type": "app_error",
                            "message": "گروه موردنظر پیدا نشد.",
                            "client_message_id": client_message_id
                        }, ensure_ascii=False)
                    )

                    continue

                is_member = await asyncio.to_thread(
                    is_conversation_member,
                    user_id,
                    conversation_id
                )

                if not is_member:

                    await websocket.send_text(
                        json.dumps({
                            "type": "app_error",
                            "message": "شما عضو این گروه نیستید.",
                            "client_message_id": client_message_id
                        }, ensure_ascii=False)
                    )

                    continue

                reply_to_message_id = data.get("reply_to_message_id")

                if (
                    reply_to_message_id is not None
                    and (
                        not isinstance(reply_to_message_id, int)
                        or isinstance(reply_to_message_id, bool)
                        or reply_to_message_id <= 0
                    )
                ):
                    await websocket.send_text(json.dumps({
                        "type": "app_error",
                        "message": "شناسه پیام مرجع معتبر نیست.",
                        "client_message_id": client_message_id
                    }, ensure_ascii=False))
                    continue

                try:
                    message_id, is_duplicate = await asyncio.to_thread(
                        save_message,
                        user_id,
                        conversation_id,
                        message_text,
                        reply_to_message_id,
                        client_message_id
                    )
                except ValueError as exc:
                    await websocket.send_text(json.dumps({
                        "type": "app_error",
                        "message": str(exc),
                        "client_message_id": client_message_id
                    }, ensure_ascii=False))
                    continue

                reply_preview = await asyncio.to_thread(
                    get_reply_preview,
                    conversation_id,
                    reply_to_message_id
                )

                group_message_data = {

                    "type": "new_message",
                    "id": message_id,
                    "client_message_id": client_message_id,
                    "sender_id": user_id,
                    "username": username,
                    "full_name": user["full_name"],
                    "profile_image_url": (
                        f"/profile/image/{user_id}"
                        if user.get("profile_image")
                        else None
                    ),
                    "conversation_id": conversation_id,
                    "conversation_type": "group",
                    "title": conversation_info["title"],
                    "content": message_text,
                    "created_at": datetime.now().isoformat(),
                    **reply_preview

                }

                sender_data = group_message_data.copy()
                sender_data["type"] = "message_sent"

                if is_duplicate:
                    await websocket.send_text(
                        json.dumps(sender_data, ensure_ascii=False)
                    )
                    print(
                        f"درخواست تکراری پیام گروهی شناسایی شد: {message_id}"
                    )
                    continue

                await send_to_user(
                    username,
                    sender_data,
                    exclude_websocket=websocket
                )

                await websocket.send_text(
                    json.dumps(
                        sender_data,
                        ensure_ascii=False
                    )
                )

                members = await asyncio.to_thread(
                    get_conversation_members,
                    conversation_id
                )

                for member in members:

                    if member["user_id"] == user_id:
                        continue

                    await send_to_user(
                        member["username"],
                        group_message_data
                    )

                    # ثبت و ارسال اعلان پیام گروهی

                    await create_and_send_notification(
                        member["username"],
                        member["user_id"],
                        user_id,
                        conversation_id,
                        message_id,
                        "group_message",
                        message_text,
                        username,
                        user["full_name"]
                    )

                print(
                    f"پیام گروهی {message_id} "
                    f"در گروه {conversation_id} ذخیره شد."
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

            client_message_id = data.get("client_message_id")

            try:
                client_message_id = str(
                    uuid.UUID(client_message_id)
                )
            except (ValueError, TypeError, AttributeError):
                await websocket.send_text(json.dumps({
                    "type": "app_error",
                    "message": "شناسه یکتای پیام معتبر نیست."
                }, ensure_ascii=False))
                continue

            reply_to_message_id = data.get("reply_to_message_id")

            # بررسی نوع اطلاعات

            if (
                not isinstance(target_username, str)
                or not isinstance(message_text, str)
                or (
                    reply_to_message_id is not None
                    and (
                        not isinstance(reply_to_message_id, int)
                        or isinstance(reply_to_message_id, bool)
                        or reply_to_message_id <= 0
                    )
                )
            ):

                await websocket.send_text(json.dumps({
                    "type": "app_error",
                    "message": "اطلاعات پیام نامعتبر است.",
                    "client_message_id": client_message_id
                }, ensure_ascii=False))

                continue

            target_username = target_username.strip()

            message_text = message_text.strip()

            if len(message_text) > 5000:

                await websocket.send_text(json.dumps({
                    "type": "app_error",
                    "message": "حداکثر طول پیام ۵۰۰۰ کاراکتر است.",
                    "client_message_id": client_message_id
                }, ensure_ascii=False))

                continue

            # بررسی خالی نبودن اطلاعات

            if (
                not target_username
                or not message_text
            ):

                await websocket.send_text(json.dumps({
                    "type": "app_error",
                    "message": "نام کاربری مقصد و متن پیام الزامی است.",
                    "client_message_id": client_message_id
                }, ensure_ascii=False))

                continue

            # جلوگیری از ارسال به خود

            if target_username == username:

                await websocket.send_text(json.dumps({
                    "type": "app_error",
                    "message": "نمی‌توانی به خودت پیام بدهی.",
                    "client_message_id": client_message_id
                }, ensure_ascii=False))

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

                await websocket.send_text(json.dumps({
                    "type": "app_error",
                    "message": "کاربر فرستنده در دیتابیس وجود ندارد.",
                    "client_message_id": client_message_id
                }, ensure_ascii=False))

                continue

            if target_id is None:

                await websocket.send_text(json.dumps({
                    "type": "app_error",
                    "message": "کاربر مقصد در دیتابیس وجود ندارد.",
                    "client_message_id": client_message_id
                }, ensure_ascii=False))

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

                await websocket.send_text(json.dumps({
                    "type": "app_error",
                    "message": "عضویت کاربران در گفت‌وگو تأیید نشد.",
                    "client_message_id": client_message_id
                }, ensure_ascii=False))

                continue

            # ذخیره پیام در دیتابیس

            try:
                message_id, is_duplicate = await asyncio.to_thread(
                    save_message,
                    sender_id,
                    conversation_id,
                    message_text,
                    reply_to_message_id,
                    client_message_id
                )
            except ValueError as exc:
                await websocket.send_text(
                    json.dumps({
                        "type": "app_error",
                        "message": str(exc),
                        "client_message_id": client_message_id
                    }, ensure_ascii=False)
                )
                continue

            reply_preview = await asyncio.to_thread(
                get_reply_preview,
                conversation_id,
                reply_to_message_id
            )

            print(
                f"پیام شماره {message_id} "
                f"در دیتابیس ذخیره شد."
            )

            # آماده‌سازی اطلاعات پیام

            message_data = {

                "type": "new_message",

                "id": message_id,

                "client_message_id": client_message_id,

                "sender_id": sender_id,

                "username": username,

                "full_name": user["full_name"],

                "profile_image_url": (
                    f"/profile/image/{sender_id}"
                    if user.get("profile_image")
                    else None
                ),

                "conversation_id": conversation_id,

                "content": message_text,

                "created_at": datetime.now().isoformat(),

                **reply_preview

            }

            # آماده‌سازی پیام برای نمایش در صفحه فرستنده

            sender_message_data = message_data.copy()

            sender_message_data["type"] = "message_sent"

            if is_duplicate:
                await websocket.send_text(
                    json.dumps(
                        sender_message_data,
                        ensure_ascii=False
                    )
                )
                print(
                    f"درخواست تکراری پیام خصوصی شناسایی شد: {message_id}"
                )
                continue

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

            # ثبت و ارسال اعلان پیام خصوصی

            await create_and_send_notification(
                target_username,
                target_id,
                sender_id,
                conversation_id,
                message_id,
                "private_message",
                message_text,
                username,
                user["full_name"]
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

    except Exception as error:

        logger.exception(
            "Unexpected WebSocket failure"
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

                    logger.exception(
                        "Failed to update last-seen timestamp"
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

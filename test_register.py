from database import register_user
from security import hash_password


# اطلاعات کاربر جدید
username = "mohammad"
full_name = "محمد"
password = "Test123456"


# هش کردن رمز عبور
hashed_password = hash_password(password)


# ثبت کاربر در دیتابیس
user_id = register_user(
    username,
    hashed_password,
    full_name
)


print("User registered successfully!")
print("User ID:", user_id)
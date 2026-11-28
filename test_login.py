from database import get_user_by_username
from security import verify_password


# اطلاعات ورود کاربر
username = "mohammad"
password = "Wrong123456"


# جست‌وجوی کاربر در دیتابیس
user = get_user_by_username(username)


if user is None:

    print("User not found")

else:

    # بررسی رمز عبور
    is_valid = verify_password(
        password,
        user["password_hash"]
    )

    if is_valid:

        print("Login successful!")
        print("Welcome:", user["full_name"])

    else:

        print("Incorrect password")
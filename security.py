from pwdlib import PasswordHash

# ساخت ابزار هش رمز عبور
password_hash = PasswordHash.recommended()


# تبدیل رمز عبور به هش
def hash_password(password):

    return password_hash.hash(password)


# بررسی رمز عبور با هش ذخیره‌شده
def verify_password(password, hashed_password):

    return password_hash.verify(password, hashed_password)
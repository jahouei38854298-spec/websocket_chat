from database import delete_expired_messages

deleted_count = delete_expired_messages()

print("تعداد پیام‌های حذف‌شده:", deleted_count)
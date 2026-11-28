
from database import get_conversation_messages

messages = get_conversation_messages(1)

print("تعداد پیام‌ها:", len(messages))

for message in messages:

    print("-------------------------")

    print("Message ID:", message["id"])
    print("Username:", message["username"])
    print("Full Name:", message["full_name"])
    print("Content:", message["content"])
    print("Created At:", message["created_at"])

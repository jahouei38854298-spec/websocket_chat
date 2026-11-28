from database import save_message

message_id = save_message(
    sender_id=1,
    conversation_id=1,
    content="سلام رضا! این پیام از Python ذخیره شده است."
)

print("Message saved successfully!")
print("Message ID:", message_id)


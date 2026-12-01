import uuid

from database import save_message


client_message_id = str(uuid.uuid4())

message_id, is_duplicate = save_message(
    sender_id=1,
    conversation_id=1,
    content="پیام آزمایشی از Python",
    client_message_id=client_message_id
)

print("Message saved successfully!")
print("Message ID:", message_id)
print("Is duplicate:", is_duplicate)

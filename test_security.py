from security import hash_password, verify_password


password = "Test123456"

hashed = hash_password(password)

print("Original password:", password)
print("Hashed password:", hashed)

print(
    "Correct password:",
    verify_password(password, hashed)
)

print(
    "Wrong password:",
    verify_password("Wrong123", hashed)
)
from getpass import getpass

from database import get_connection
from security import hash_password


def main():
    print("Initial administrator setup")
    print("Username: admin")

    full_name = input("Administrator display name: ").strip()

    if not full_name:
        raise SystemExit("Display name cannot be empty.")

    password = getpass("New administrator password: ")
    confirmation = getpass("Confirm administrator password: ")

    if password != confirmation:
        raise SystemExit("Passwords do not match.")

    if len(password) < 12:
        raise SystemExit("Password must contain at least 12 characters.")

    password_hash = hash_password(password)

    connection = get_connection()

    try:
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT GET_LOCK('websocket_chat_initial_admin_bootstrap', 10)"
            )

            lock_result = cursor.fetchone()

            if not lock_result or lock_result[0] != 1:
                raise RuntimeError("Could not acquire administrator setup lock.")

            cursor.execute("SELECT COUNT(*) FROM users")
            user_count = cursor.fetchone()[0]

            if user_count != 0:
                raise RuntimeError(
                    "Administrator setup refused: the users table is not empty."
                )

            cursor.execute(
                """
                INSERT INTO users
                    (username, password_hash, full_name, role, account_status)
                VALUES
                    ('admin', %s, %s, 'admin', 'active')
                """,
                (password_hash, full_name)
            )

            connection.commit()
            print("Initial administrator created successfully.")

    except Exception:
        connection.rollback()
        raise

    finally:
        try:
            with connection.cursor() as cursor:
                cursor.execute(
                    "SELECT RELEASE_LOCK('websocket_chat_initial_admin_bootstrap')"
                )
        except Exception:
            pass

        connection.close()


if __name__ == "__main__":
    main()

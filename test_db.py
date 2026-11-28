from database import get_connection


try:

    connection = get_connection()

    print("اتصال به MySQL موفق بود!")

    with connection.cursor() as cursor:

        cursor.execute("SELECT DATABASE(), VERSION()")

        result = cursor.fetchone()

        print("Database:", result[0])
        print("MySQL Version:", result[1])


except Exception as error:

    print("خطا در اتصال به MySQL:")
    print(error)


finally:

    if "connection" in locals():
        connection.close()
        print("اتصال بسته شد.")

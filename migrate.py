import aiosqlite
import asyncio

DB_PATH = "starwars_people.db"

async def create_table():
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("""
            CREATE TABLE IF NOT EXISTS people (
                id INTEGER PRIMARY KEY,
                name TEXT NOT NULL,
                birth_year TEXT,
                eye_color TEXT,
                gender TEXT,
                hair_color TEXT,
                homeworld TEXT,
                mass TEXT,
                skin_color TEXT
            )
        """)
        await db.commit()
        print("Таблица 'people' создана или уже существует.")

if __name__ == "__main__":
    asyncio.run(create_table())

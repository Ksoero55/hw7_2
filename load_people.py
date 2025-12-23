import aiohttp
import aiosqlite
import asyncio
import json

DB_PATH = "starwars_people.db"
BASE_URL = "https://www.swapi.tech/api"

async def fetch_all_people_urls(session):
    """Асинхронно получает все URL персонажей с пагинацией."""
    urls = []
    url = f"{BASE_URL}/people"
    async with session.get(url) as response:
        if response.status != 200:
            print(f"Ошибка при получении списка: {response.status}")
            return urls
        data = await response.json()
        results = data.get("results", [])
        urls.extend([person["url"] for person in results if "url" in person])
        
        # Обработка пагинации
        while data.get("next"):
            async with session.get(data["next"]) as next_response:
                if next_response.status != 200:
                    print(f"Ошибка при пагинации: {next_response.status}")
                    break
                data = await next_response.json()
                results = data.get("results", [])
                urls.extend([person["url"] for person in results if "url" in person])
    
    print(f"Найдено {len(urls)} URL персонажей.")
    return urls

async def fetch_person_details(session, person_url):
    """Асинхронно получает детали персонажа по URL."""
    try:
        async with session.get(person_url) as response:
            if response.status == 200:
                data = await response.json()
                if "result" in data and "properties" in data["result"]:
                    properties = data["result"]["properties"]
                    url_clean = properties["url"].rstrip('/')
                    url_parts = url_clean.split('/')
                    if len(url_parts) >= 2:
                        try:
                            person_id = int(url_parts[-1])
                        except ValueError:
                            print(f"Не удалось извлечь ID из {properties['url']} (parts: {url_parts})")
                            return None
                    else:
                        print(f"Неправильный URL: {properties['url']}")
                        return None
                    
                    return {
                        "id": person_id,
                        "name": properties.get("name", ""),
                        "birth_year": properties.get("birth_year", ""),
                        "eye_color": properties.get("eye_color", ""),
                        "gender": properties.get("gender", ""),
                        "hair_color": properties.get("hair_color", ""),
                        "homeworld": properties.get("homeworld", ""),
                        "mass": properties.get("mass", ""),
                        "skin_color": properties.get("skin_color", "")
                    }
                else:
                    print(f"Неправильная структура данных для {person_url}")
                    return None
            elif response.status == 404:
                print(f"Персонаж не найден (404) для {person_url} - пропускаем.")
                return None
            else:
                print(f"Ошибка при загрузке {person_url}: {response.status}")
                return None
    except Exception as e:
        print(f"Исключение при загрузке {person_url}: {e}")
        return None

async def insert_person(db, person_data):
    """Асинхронно вставляет персонажа в БД."""
    if person_data:
        try:
            await db.execute("""
                INSERT OR REPLACE INTO people 
                (id, name, birth_year, eye_color, gender, hair_color, homeworld, mass, skin_color)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                person_data["id"], person_data["name"], person_data["birth_year"],
                person_data["eye_color"], person_data["gender"], person_data["hair_color"],
                person_data["homeworld"], person_data["mass"], person_data["skin_color"]
            ))
            await db.commit()
            print(f"Вставлен персонаж: {person_data['name']} (ID {person_data['id']})")
        except Exception as e:
            print(f"Ошибка вставки в БД для ID {person_data['id']}: {e}")

async def load_all_people():
    """Основная асинхронная функция: загружает всех персонажей параллельно."""
    # Таймаут для сессии (30 сек на запрос)
    timeout = aiohttp.ClientTimeout(total=30)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        # Получаем все URL
        urls = await fetch_all_people_urls(session)
        
        # Асинхронно загружаем детали параллельно (семафор для лимита запросов, уменьшен до 7)
        semaphore = asyncio.Semaphore(7)
        
        async def fetch_and_insert(url):
            async with semaphore:
                person_data = await fetch_person_details(session, url)
                async with aiosqlite.connect(DB_PATH) as db:
                    await insert_person(db, person_data)
        
        # Запускаем параллельные задачи (return_exceptions=True для игнора исключений)
        tasks = [fetch_and_insert(url) for url in urls]
        await asyncio.gather(*tasks, return_exceptions=True)
    
    print("Загрузка завершена. Все персонажи сохранены в БД.")

if __name__ == "__main__":
    # Убедимся, что таблица существует (нужно запустить migrate.py заранее)
    asyncio.run(load_all_people())

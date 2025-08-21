import sqlite3
import sys

def check_database(db_path='sitemap_data.db'):
    """Проверка содержимого базы данных"""
    try:
        conn = sqlite3.connect(db_path)
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        
        # Общее количество
        cursor.execute('SELECT COUNT(*) as count FROM sitemap_pages')
        total = cursor.fetchone()['count']
        print(f"Всего URL в базе: {total}")
        
        # Первые 10 записей
        cursor.execute('SELECT * FROM sitemap_pages LIMIT 10')
        rows = cursor.fetchall()
        
        print("\nПервые 10 записей:")
        for row in rows:
            print(f"ID: {row['id']}")
            print(f"URL: {row['url']}")
            print(f"Sitemap: {row['sitemap_url']}")
            print(f"Created: {row['created_at']}")
            print("---")
            
        conn.close()
        
    except sqlite3.Error as e:
        print(f"Ошибка базы данных: {e}")
        sys.exit(1)

if __name__ == "__main__":
    check_database()
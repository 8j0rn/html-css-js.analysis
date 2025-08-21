import os
import asyncio
import aiohttp
import aiofiles
import xml.etree.ElementTree as ET
from typing import List, Set, Optional, Tuple
from urllib.parse import urlparse, urljoin
import logging
from dataclasses import dataclass
from datetime import datetime
import sqlite3
from contextlib import contextmanager
import dotenv

# Загрузка переменных окружения
dotenv.load_dotenv()

# Настройка логирования
logging.basicConfig(
    level=os.getenv('LOG_LEVEL', 'INFO'),
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('sitemap_crawler.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

@dataclass
class SitemapConfig:
    sitemap_url: str
    database_path: str
    request_timeout: int
    max_retries: int

class DatabaseManager:
    def __init__(self, db_path: str):
        self.db_path = db_path
        self.connection = None
    
    @contextmanager
    def get_connection(self):
        """Контекстный менеджер для соединения с БД"""
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        try:
            yield conn
            conn.commit()
        except Exception as e:
            conn.rollback()
            raise e
        finally:
            conn.close()
    
    def initialize_database(self):
        """Инициализация базы данных и создание таблицы"""
        with self.get_connection() as conn:
            cursor = conn.cursor()
            
            # Создаем таблицу если не существует
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS sitemap_pages (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    url TEXT UNIQUE NOT NULL,
                    sitemap_url TEXT NOT NULL,
                    last_modified TIMESTAMP NULL,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            ''')
            
            # Создаем индекс для быстрого поиска
            cursor.execute('CREATE INDEX IF NOT EXISTS idx_url ON sitemap_pages(url)')
            cursor.execute('CREATE INDEX IF NOT EXISTS idx_sitemap_url ON sitemap_pages(sitemap_url)')
            
            logger.info("База данных инициализирована")
    
    def clear_previous_data(self):
        """Очистка предыдущих данных из таблицы"""
        with self.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('DELETE FROM sitemap_pages')
            logger.info("Предыдущие данные очищены из таблицы")
    
    def url_exists(self, url: str) -> bool:
        """Проверяет, существует ли URL в базе"""
        with self.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('SELECT 1 FROM sitemap_pages WHERE url = ?', (url,))
            return cursor.fetchone() is not None
    
    def save_urls(self, urls: List[str], sitemap_url: str) -> int:
        """Сохранение списка URL в базу данных"""
        if not urls:
            return 0
        
        saved_count = 0
        with self.get_connection() as conn:
            cursor = conn.cursor()
            
            for url in urls:
                try:
                    # Вставляем URL, игнорируя дубликаты (благодаря UNIQUE constraint)
                    cursor.execute('''
                        INSERT OR IGNORE INTO sitemap_pages (url, sitemap_url)
                        VALUES (?, ?)
                    ''', (url, sitemap_url))
                    
                    if cursor.rowcount > 0:
                        saved_count += 1
                        
                except sqlite3.Error as e:
                    logger.warning(f"Ошибка при сохранении URL {url}: {e}")
        
        return saved_count
    
    def get_total_urls_count(self) -> int:
        """Получение общего количества URL в базе"""
        with self.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('SELECT COUNT(*) as count FROM sitemap_pages')
            result = cursor.fetchone()
            return result['count'] if result else 0

class SitemapProcessor:
    def __init__(self, config: SitemapConfig):
        self.config = config
        self.db_manager = DatabaseManager(config.database_path)
        self.processed_sitemaps: Set[str] = set()
        self.found_urls: Set[str] = set()
        
    async def initialize(self):
        """Инициализация процессора"""
        self.db_manager.initialize_database()
        self.db_manager.clear_previous_data()
        logger.info("Процессор инициализирован")
    
    async def fetch_sitemap(self, session: aiohttp.ClientSession, url: str) -> Optional[str]:
        """Асинхронная загрузка sitemap"""
        for attempt in range(self.config.max_retries):
            try:
                async with session.get(url, timeout=aiohttp.ClientTimeout(total=self.config.request_timeout)) as response:
                    if response.status == 200:
                        content = await response.text()
                        logger.debug(f"Успешно загружен sitemap: {url}")
                        return content
                    else:
                        logger.warning(f"Ошибка HTTP {response.status} для {url}, попытка {attempt + 1}")
            except (aiohttp.ClientError, asyncio.TimeoutError) as e:
                logger.warning(f"Ошибка загрузки {url}: {e}, попытка {attempt + 1}")
            
            if attempt < self.config.max_retries - 1:
                await asyncio.sleep(2 ** attempt)  # Экспоненциальная задержка
        
        logger.error(f"Не удалось загрузить sitemap: {url} после {self.config.max_retries} попыток")
        return None
    
    def parse_sitemap(self, xml_content: str, sitemap_url: str) -> Tuple[List[str], List[str]]:
        """Парсинг sitemap и извлечение URL страниц и других sitemaps"""
        try:
            root = ET.fromstring(xml_content)
            
            # Пространства имен для sitemap
            namespace = {'sitemap': 'http://www.sitemaps.org/schemas/sitemap/0.9'}
            
            page_urls = []
            sitemap_urls = []
            
            # Проверяем, является ли это индексным sitemap
            sitemap_elements = root.findall('.//sitemap:sitemap', namespace)
            if sitemap_elements:
                for sitemap in sitemap_elements:
                    loc = sitemap.find('sitemap:loc', namespace)
                    if loc is not None and loc.text:
                        sitemap_urls.append(loc.text.strip())
            
            # Ищем URL страниц
            url_elements = root.findall('.//sitemap:url', namespace)
            if url_elements:
                for url_elem in url_elements:
                    loc = url_elem.find('sitemap:loc', namespace)
                    if loc is not None and loc.text:
                        page_urls.append(loc.text.strip())
            
            # Если не найдено стандартных элементов, пробуем простой парсинг
            if not page_urls and not sitemap_urls:
                # Простой поиск всех <loc> элементов
                for elem in root.iter():
                    if elem.tag.endswith('loc') and elem.text:
                        text = elem.text.strip()
                        if text.endswith('.xml'):
                            sitemap_urls.append(text)
                        else:
                            page_urls.append(text)
            
            logger.info(f"Найдено {len(page_urls)} страниц и {len(sitemap_urls)} sitemaps в {sitemap_url}")
            return page_urls, sitemap_urls
            
        except ET.ParseError as e:
            logger.error(f"Ошибка парсинга XML из {sitemap_url}: {e}")
            return [], []
    
    async def process_sitemap(self, session: aiohttp.ClientSession, sitemap_url: str):
        """Обработка одного sitemap"""
        if sitemap_url in self.processed_sitemaps:
            return
        
        self.processed_sitemaps.add(sitemap_url)
        logger.info(f"Обработка sitemap: {sitemap_url}")
        
        xml_content = await self.fetch_sitemap(session, sitemap_url)
        if not xml_content:
            return
        
        page_urls, sitemap_urls = self.parse_sitemap(xml_content, sitemap_url)
        
        # Сохраняем найденные URL страниц
        if page_urls:
            self.found_urls.update(page_urls)
            saved_count = self.db_manager.save_urls(page_urls, sitemap_url)
            logger.info(f"Сохранено {saved_count} URL из {sitemap_url}")
        
        # Рекурсивно обрабатываем найденные sitemaps
        if sitemap_urls:
            tasks = []
            for new_sitemap_url in sitemap_urls:
                if new_sitemap_url not in self.processed_sitemaps:
                    tasks.append(self.process_sitemap(session, new_sitemap_url))
            
            if tasks:
                await asyncio.gather(*tasks)
    
    async def run(self):
        """Основной метод запуска обработки"""
        logger.info("Запуск обработки sitemap")
        
        # Инициализация
        await self.initialize()
        
        # Создание HTTP сессии
        connector = aiohttp.TCPConnector(limit=10, limit_per_host=5)
        async with aiohttp.ClientSession(connector=connector) as session:
            # Начинаем обработку с основного sitemap
            await self.process_sitemap(session, self.config.sitemap_url)
        
        total_in_db = self.db_manager.get_total_urls_count()
        logger.info(f"Обработка завершена. Найдено {len(self.found_urls)} уникальных URL")
        logger.info(f"Обработано {len(self.processed_sitemaps)} sitemaps")
        logger.info(f"Сохранено в базе: {total_in_db} URL")

def get_config() -> SitemapConfig:
    """Получение конфигурации из переменных окружения"""
    return SitemapConfig(
        sitemap_url=os.getenv('SITEMAP_URL'),
        database_path=os.getenv('DATABASE_PATH', 'sitemap_data.db'),
        request_timeout=int(os.getenv('REQUEST_TIMEOUT', '30')),
        max_retries=int(os.getenv('MAX_RETRIES', '3'))
    )

async def main():
    """Основная функция"""
    try:
        config = get_config()
        
        if not config.sitemap_url:
            raise ValueError("SITEMAP_URL не указан в .env файле")
        
        processor = SitemapProcessor(config)
        await processor.run()
        
    except Exception as e:
        logger.error(f"Критическая ошибка: {e}")
        raise

if __name__ == "__main__":
    asyncio.run(main())
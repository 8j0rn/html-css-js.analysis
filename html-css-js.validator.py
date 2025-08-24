import os
import asyncio
import aiohttp
import aiofiles
import sqlite3
import json
import time
from typing import List, Dict, Optional, Tuple
from dataclasses import dataclass
from datetime import datetime
import logging
from contextlib import contextmanager
from urllib.parse import urljoin, urlparse
from bs4 import BeautifulSoup
import requests
from selenium import webdriver
from selenium.webdriver.common.by import By
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
from selenium.common.exceptions import WebDriverException, TimeoutException
import dotenv

# Загрузка переменных окружения
dotenv.load_dotenv()

# Настройка логирования
logging.basicConfig(
    level=os.getenv('LOG_LEVEL', 'INFO'),
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('page_validator.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

@dataclass
class ValidatorConfig:
    database_path: str
    selenium_driver_path: str
    headless_browser: bool
    concurrent_requests: int
    request_timeout: int
    use_online_validators: bool
    max_errors_to_show: int

class DatabaseManager:
    def __init__(self, db_path: str):
        self.db_path = db_path
    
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
    
    def initialize_validation_tables(self):
        """Инициализация таблиц для результатов валидации"""
        with self.get_connection() as conn:
            cursor = conn.cursor()
            
            # Таблица для результатов проверки страниц
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS page_validation (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    url TEXT NOT NULL UNIQUE,
                    load_time_ms INTEGER,
                    status_code INTEGER,
                    html_errors TEXT,
                    css_errors TEXT,
                    js_errors TEXT,
                    validation_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            ''')
            
            # Таблица для отдельных CSS ошибок
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS css_validation_details (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    url TEXT NOT NULL,
                    css_url TEXT NOT NULL,
                    errors TEXT,
                    validation_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            ''')
            
            logger.info("Таблицы валидации инициализированы")
    
    def get_urls_to_validate(self, limit: int = None) -> List[str]:
        """Получение URL для валидации"""
        with self.get_connection() as conn:
            cursor = conn.cursor()
            query = '''
                SELECT url FROM sitemap_pages 
                WHERE url NOT IN (SELECT url FROM page_validation)
            '''
            if limit:
                query += f' LIMIT {limit}'
            
            cursor.execute(query)
            return [row['url'] for row in cursor.fetchall()]
    
    def save_validation_result(self, url: str, load_time_ms: int, status_code: int,
                             html_errors: str, css_errors: str, js_errors: str):
        """Сохранение результатов валидации страницы"""
        with self.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                INSERT OR REPLACE INTO page_validation 
                (url, load_time_ms, status_code, html_errors, css_errors, js_errors)
                VALUES (?, ?, ?, ?, ?, ?)
            ''', (url, load_time_ms, status_code, html_errors, css_errors, js_errors))
    
    def save_css_validation_details(self, url: str, css_url: str, errors: str):
        """Сохранение детальных результатов CSS валидации"""
        with self.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                INSERT INTO css_validation_details (url, css_url, errors)
                VALUES (?, ?, ?)
            ''', (url, css_url, errors))
    
    def get_validation_stats(self):
        """Получение статистики валидации"""
        with self.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                SELECT 
                    COUNT(*) as total,
                    SUM(CASE WHEN status_code = 200 THEN 1 ELSE 0 END) as successful,
                    SUM(CASE WHEN status_code != 200 THEN 1 ELSE 0 END) as failed,
                    AVG(load_time_ms) as avg_load_time,
                    SUM(CASE WHEN html_errors IS NOT NULL THEN 1 ELSE 0 END) as html_errors,
                    SUM(CASE WHEN css_errors IS NOT NULL THEN 1 ELSE 0 END) as css_errors,
                    SUM(CASE WHEN js_errors IS NOT NULL THEN 1 ELSE 0 END) as js_errors
                FROM page_validation
            ''')
            return cursor.fetchone()

class PageValidator:
    def __init__(self, config: ValidatorConfig):
        self.config = config
        self.db_manager = DatabaseManager(config.database_path)
        self.driver = None
    
    async def initialize(self):
        """Инициализация валидатора"""
        self.db_manager.initialize_validation_tables()
        if not self.config.use_online_validators:
            self._init_selenium_driver()
        logger.info("Валидатор инициализирован")
    
    def _init_selenium_driver(self):
        """Инициализация Selenium WebDriver"""
        try:
            chrome_options = Options()
            if self.config.headless_browser:
                chrome_options.add_argument("--headless")
            chrome_options.add_argument("--no-sandbox")
            chrome_options.add_argument("--disable-dev-shm-usage")
            chrome_options.add_argument("--disable-gpu")
            chrome_options.add_argument("--window-size=1920,1080")
            
            self.driver = webdriver.Chrome(
                executable_path=self.config.selenium_driver_path,
                options=chrome_options
            )
            self.driver.set_page_load_timeout(self.config.request_timeout)
            logger.info("Selenium WebDriver инициализирован")
        except Exception as e:
            logger.error(f"Ошибка инициализации WebDriver: {e}")
            raise
    
    def close(self):
        """Закрытие ресурсов"""
        if self.driver:
            self.driver.quit()
            logger.info("WebDriver закрыт")
    
    async def validate_page(self, url: str) -> Dict:
        """Полная валидация страницы"""
        logger.info(f"Валидация страницы: {url}")
        
        result = {
            'url': url,
            'load_time_ms': None,
            'status_code': None,
            'html_errors': None,
            'css_errors': None,
            'js_errors': None
        }
        
        try:
            # 1. Проверка скорости загрузки и статуса
            load_time, status_code = await self.measure_load_time(url)
            result['load_time_ms'] = load_time
            result['status_code'] = status_code
            
            if status_code != 200:
                logger.warning(f"Страница {url} вернула статус {status_code}")
                return result
            
            # 2. Валидация HTML (онлайн)
            html_errors = await self.validate_html_online(url)
            result['html_errors'] = json.dumps(html_errors) if html_errors else None
            
            # 3. Валидация CSS (онлайн)
            css_errors = await self.validate_css_online(url)
            result['css_errors'] = json.dumps(css_errors) if css_errors else None
            
            # 4. Валидация JavaScript (только если не используем онлайн валидаторы)
            if not self.config.use_online_validators:
                js_errors = await self.validate_javascript(url)
                result['js_errors'] = json.dumps(js_errors) if js_errors else None
            
        except Exception as e:
            logger.error(f"Ошибка при валидации {url}: {e}")
        
        return result
    
    async def measure_load_time(self, url: str) -> Tuple[int, int]:
        """Измерение времени загрузки страницы"""
        start_time = time.time()
        status_code = None
        
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(url, timeout=self.config.request_timeout) as response:
                    status_code = response.status
                    if status_code == 200:
                        await response.text()  # Дожидаемся полной загрузки контента
        
        except Exception as e:
            logger.warning(f"Ошибка загрузки {url}: {e}")
            status_code = 0
        
        load_time_ms = int((time.time() - start_time) * 1000)
        return load_time_ms, status_code
    
    async def validate_html_online(self, url: str) -> Optional[List[Dict]]:
        """Валидация HTML через онлайн сервис"""
        try:
            # Используем онлайн валидатор W3C
            validator_url = f"https://validator.w3.org/nu/?out=json&doc={url}"
            
            async with aiohttp.ClientSession() as session:
                async with session.get(validator_url, timeout=30) as response:
                    if response.status == 200:
                        result = await response.json()
                        errors = [msg for msg in result.get('messages', []) 
                                 if msg.get('type') == 'error']
                        return errors if errors else None
            
        except Exception as e:
            logger.warning(f"Ошибка онлайн HTML валидации для {url}: {e}")
        
        return None
    
    async def validate_css_online(self, url: str) -> Optional[List[Dict]]:
        """Валидация CSS через онлайн сервис"""
        try:
            # Получаем все CSS файлы со страницы
            async with aiohttp.ClientSession() as session:
                async with session.get(url, timeout=self.config.request_timeout) as response:
                    if response.status == 200:
                        html_content = await response.text()
                        soup = BeautifulSoup(html_content, 'html.parser')
                        
                        css_errors = []
                        css_links = soup.find_all('link', rel='stylesheet')
                        
                        for link in css_links:
                            css_url = link.get('href')
                            if css_url:
                                full_css_url = urljoin(url, css_url)
                                errors = await self.validate_single_css_online(full_css_url, url)
                                if errors:
                                    css_errors.extend(errors)
                        
                        return css_errors if css_errors else None
                        
        except Exception as e:
            logger.error(f"Ошибка CSS валидации для {url}: {e}")
        
        return None
    
    async def validate_single_css_online(self, css_url: str, source_url: str) -> List[Dict]:
        """Валидация одного CSS файла через онлайн сервис"""
        errors = []
        try:
            # W3C CSS Validator API
            validator_url = f"https://jigsaw.w3.org/css-validator/validator"
            params = {
                'uri': css_url,
                'output': 'json',
                'profile': 'css3',
                'warning': '0'
            }
            
            async with aiohttp.ClientSession() as session:
                async with session.get(validator_url, params=params, timeout=30) as response:
                    if response.status == 200:
                        result = await response.json()
                        if 'cssvalidation' in result and 'errors' in result['cssvalidation']:
                            errors = result['cssvalidation']['errors']
                            # Сохраняем детальные ошибки
                            self.db_manager.save_css_validation_details(
                                source_url, css_url, json.dumps(errors)
                            )
            
        except Exception as e:
            logger.warning(f"Ошибка онлайн валидации CSS {css_url}: {e}")
        
        return errors
    
    async def validate_javascript(self, url: str) -> Optional[List[str]]:
        """Валидация JavaScript через Selenium"""
        if not self.driver:
            return None
            
        js_errors = []
        
        try:
            self.driver.get(url)
            
            # Ждем полной загрузки страницы
            WebDriverWait(self.driver, 10).until(
                EC.presence_of_element_located((By.TAG_NAME, "body"))
            )
            
            # Проверяем наличие ошибок в консоли
            try:
                logs = self.driver.get_log('browser')
                for log in logs:
                    if log['level'] == 'SEVERE':
                        js_errors.append(log['message'])
            except:
                pass  # Некоторые драйверы не поддерживают получение логов
            
            # Проверяем основные элементы на странице
            try:
                body = self.driver.find_element(By.TAG_NAME, 'body')
                if not body.is_displayed():
                    js_errors.append("Body element is not displayed")
            except Exception as e:
                js_errors.append(f"DOM error: {str(e)}")
                
        except (WebDriverException, TimeoutException) as e:
            js_errors.append(f"Browser error: {str(e)}")
        except Exception as e:
            logger.error(f"Ошибка JS валидации для {url}: {e}")
        
        return js_errors if js_errors else None
    
    async def run_validation(self, max_urls: int = None):
        """Запуск процесса валидации"""
        urls = self.db_manager.get_urls_to_validate(max_urls)
        total_urls = len(urls)
        
        if not urls:
            logger.info("Нет URL для валидации")
            return
        
        logger.info(f"Начинаем валидацию {total_urls} URL")
        
        # Ограничиваем количество одновременных запросов
        semaphore = asyncio.Semaphore(self.config.concurrent_requests)
        
        async def validate_with_semaphore(url):
            async with semaphore:
                result = await self.validate_page(url)
                self.db_manager.save_validation_result(
                    result['url'], result['load_time_ms'], result['status_code'],
                    result['html_errors'], result['css_errors'], result['js_errors']
                )
                return result
        
        # Запускаем валидацию параллельно
        tasks = [validate_with_semaphore(url) for url in urls]
        results = await asyncio.gather(*tasks, return_exceptions=True)
        
        # Логируем ошибки
        for result in results:
            if isinstance(result, Exception):
                logger.error(f"Ошибка при валидации: {result}")
        
        logger.info(f"Валидация завершена. Обработано {total_urls} URL")

class ReportGenerator:
    def __init__(self, config: ValidatorConfig):
        self.db_manager = DatabaseManager(config.database_path)
        self.max_errors_to_show = config.max_errors_to_show
    
    def generate_html_report(self, output_file: str = 'validation_report.html'):
        """Генерация HTML отчета"""
        stats = self.db_manager.get_validation_stats()
        
        with self.db_manager.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                SELECT url, html_errors, css_errors, js_errors, load_time_ms, status_code
                FROM page_validation 
                ORDER BY load_time_ms DESC
            ''')
            results = cursor.fetchall()
        
        # Генерация HTML
        html_content = f"""
        <!DOCTYPE html>
        <html>
        <head>
            <title>Validation Report</title>
            <style>
                body {{ font-family: Arial, sans-serif; margin: 40px; }}
                .stats {{ background: #f5f5f5; padding: 20px; border-radius: 5px; margin-bottom: 20px; }}
                .error {{ background: #ffe6e6; padding: 15px; margin: 10px 0; border-left: 4px solid red; }}
                .warning {{ background: #fff3cd; padding: 15px; margin: 10px 0; border-left: 4px solid orange; }}
                .success {{ background: #e6ffe6; padding: 15px; margin: 10px 0; border-left: 4px solid green; }}
                table {{ width: 100%; border-collapse: collapse; margin: 20px 0; }}
                th, td {{ padding: 10px; text-align: left; border-bottom: 1px solid #ddd; }}
                th {{ background-color: #f2f2f2; }}
                .slow {{ color: #e74c3c; font-weight: bold; }}
                .fast {{ color: #27ae60; }}
            </style>
        </head>
        <body>
            <h1>Website Validation Report</h1>
            
            <div class="stats">
                <h2>📊 Statistics</h2>
                <p><strong>Total URLs:</strong> {stats['total']}</p>
                <p><strong>Successful (200):</strong> {stats['successful']}</p>
                <p><strong>Failed:</strong> {stats['failed']}</p>
                <p><strong>Average Load Time:</strong> {stats['avg_load_time']:.2f} ms</p>
                <p><strong>Pages with HTML errors:</strong> {stats['html_errors']}</p>
                <p><strong>Pages with CSS errors:</strong> {stats['css_errors']}</p>
                <p><strong>Pages with JS errors:</strong> {stats['js_errors']}</p>
            </div>
            
            <h2>📋 Detailed Results</h2>
            <table>
                <tr>
                    <th>URL</th>
                    <th>Status</th>
                    <th>Load Time</th>
                    <th>HTML Errors</th>
                    <th>CSS Errors</th>
                    <th>JS Errors</th>
                </tr>
                {"".join(self._format_table_row(row) for row in results)}
            </table>
            
            <h2>🚨 Errors Details</h2>
            {"".join(self._format_error_details(row) for row in results if self._has_errors(row))}
        </body>
        </html>
        """
        
        with open(output_file, 'w', encoding='utf-8') as f:
            f.write(html_content)
        
        logger.info(f"HTML отчет сохранен в {output_file}")
    
    def _has_errors(self, row):
        """Проверяет есть ли ошибки в строке"""
        return (row['html_errors'] or row['css_errors'] or row['js_errors'] or 
                row['status_code'] != 200)
    
    def _format_table_row(self, row):
        """Форматирование строки таблицы"""
        status_class = "success" if row['status_code'] == 200 else "error"
        status_text = "✅ 200" if row['status_code'] == 200 else f"❌ {row['status_code']}"
        
        load_time_class = "slow" if row['load_time_ms'] and row['load_time_ms'] > 3000 else "fast"
        load_time_text = f"{row['load_time_ms']} ms" if row['load_time_ms'] else "N/A"
        
        html_errors = len(json.loads(row['html_errors'])) if row['html_errors'] else 0
        css_errors = len(json.loads(row['css_errors'])) if row['css_errors'] else 0
        js_errors = len(json.loads(row['js_errors'])) if row['js_errors'] else 0
        
        return f"""
        <tr>
            <td><a href="{row['url']}" target="_blank">{row['url'][:50]}...</a></td>
            <td class="{status_class}">{status_text}</td>
            <td class="{load_time_class}">{load_time_text}</td>
            <td>{html_errors if html_errors > 0 else '✅'}</td>
            <td>{css_errors if css_errors > 0 else '✅'}</td>
            <td>{js_errors if js_errors > 0 else '✅'}</td>
        </tr>
        """
    
    def _format_error_details(self, row):
        """Форматирование деталей ошибок"""
        if not self._has_errors(row):
            return ""
        
        errors_html = ""
        
        if row['status_code'] != 200:
            errors_html += f"<p><strong>HTTP Error:</strong> Status code {row['status_code']}</p>"
        
        if row['html_errors']:
            html_errors = json.loads(row['html_errors'])
            errors_html += f"<p><strong>HTML Errors ({len(html_errors)}):</strong></p><ul>"
            for error in html_errors[:5]:  # Показываем первые 5 ошибок
                errors_html += f"<li>{error.get('message', 'Unknown error')}</li>"
            errors_html += "</ul>"
        
        if row['css_errors']:
            css_errors = json.loads(row['css_errors'])
            errors_html += f"<p><strong>CSS Errors ({len(css_errors)}):</strong></p><ul>"
            for error in css_errors[:5]:
                errors_html += f"<li>{error}</li>"
            errors_html += "</ul>"
        
        if row['js_errors']:
            js_errors = json.loads(row['js_errors'])
            errors_html += f"<p><strong>JS Errors ({len(js_errors)}):</strong></p><ul>"
            for error in js_errors[:5]:
                errors_html += f"<li>{error}</li>"
            errors_html += "</ul>"
        
        return f"""
        <div class="error">
            <h3><a href="{row['url']}" target="_blank">{row['url']}</a></h3>
            <p>Load time: {row['load_time_ms']} ms</p>
            {errors_html}
        </div>
        """
    
    def generate_markdown_report(self, output_file: str = 'validation_report.md'):
        """Генерация Markdown отчета"""
        stats = self.db_manager.get_validation_stats()
        
        md_content = f"""
# Website Validation Report

## 📊 Summary

- **Total URLs**: {stats['total']}
- **Successful (200)**: {stats['successful']}
- **Failed**: {stats['failed']}
- **Success rate**: {(stats['successful'] / stats['total'] * 100):.1f}% 
- **Average Load Time**: {stats['avg_load_time']:.2f} ms
- **Pages with HTML errors**: {stats['html_errors']}
- **Pages with CSS errors**: {stats['css_errors']}
- **Pages with JS errors**: {stats['js_errors']}

## 📋 Detailed Results

| URL | Status | Load Time (ms) | HTML Errors | CSS Errors | JS Errors |
|-----|--------|---------------|-------------|------------|-----------|
"""
        
        with self.db_manager.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                SELECT url, status_code, load_time_ms, html_errors, css_errors, js_errors 
                FROM page_validation ORDER BY load_time_ms DESC
            ''')
            
            for row in cursor.fetchall():
                status = "✅ 200" if row['status_code'] == 200 else f"❌ {row['status_code']}"
                load_time = f"{row['load_time_ms']}" if row['load_time_ms'] else "N/A"
                html_errors = len(json.loads(row['html_errors'])) if row['html_errors'] else "✅"
                css_errors = len(json.loads(row['css_errors'])) if row['css_errors'] else "✅"
                js_errors = len(json.loads(row['js_errors'])) if row['js_errors'] else "✅"
                
                md_content += f"| {row['url'][:40]}... | {status} | {load_time} | {html_errors} | {css_errors} | {js_errors} |\n"
        
        # Добавляем секцию с ошибками
        md_content += "\n## 🚨 Error Details\n\n"
        
        with self.db_manager.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                SELECT url, status_code, html_errors, css_errors, js_errors 
                FROM page_validation 
                WHERE status_code != 200 OR html_errors IS NOT NULL 
                OR css_errors IS NOT NULL OR js_errors IS NOT NULL
                ORDER BY url
            ''')
            
            for row in cursor.fetchall():
                if row['status_code'] != 200 or row['html_errors'] or row['css_errors'] or row['js_errors']:
                    md_content += f"### {row['url']}\n\n"
                    
                    if row['status_code'] != 200:
                        md_content += f"- **HTTP Error**: Status code {row['status_code']}\n"
                    
                    if row['html_errors']:
                        html_errors = json.loads(row['html_errors'])
                        md_content += f"- **HTML Errors ({len(html_errors)})**:\n"
                        for error in html_errors[:3]:
                            md_content += f"  - {error.get('message', 'Unknown error')}\n"
                    
                    if row['css_errors']:
                        css_errors = json.loads(row['css_errors'])
                        md_content += f"- **CSS Errors ({len(css_errors)})**:\n"
                        for error in css_errors[:3]:
                            md_content += f"  - {error}\n"
                    
                    if row['js_errors']:
                        js_errors = json.loads(row['js_errors'])
                        md_content += f"- **JS Errors ({len(js_errors)})**:\n"
                        for error in js_errors[:3]:
                            md_content += f"  - {error}\n"
                    
                    md_content += "\n"
        
        with open(output_file, 'w', encoding='utf-8') as f:
            f.write(md_content)
        
        logger.info(f"Markdown отчет сохранен в {output_file}")

def get_config() -> ValidatorConfig:
    """Получение конфигурации"""
    return ValidatorConfig(
        database_path=os.getenv('DATABASE_PATH', 'sitemap_data.db'),
        selenium_driver_path=os.getenv('SELENIUM_DRIVER_PATH', 'chromedriver'),
        headless_browser=os.getenv('HEADLESS_BROWSER', 'true').lower() == 'true',
        concurrent_requests=int(os.getenv('CONCURRENT_REQUESTS', '5')),
        request_timeout=int(os.getenv('REQUEST_TIMEOUT', '30')),
        use_online_validators=os.getenv('USE_ONLINE_VALIDATORS', 'true').lower() == 'true',
        max_errors_to_show=int(os.getenv('MAX_ERRORS_TO_SHOW', '50'))
    )

async def main():
    """Основная функция"""
    try:
        config = get_config()
        
        validator = PageValidator(config)
        await validator.initialize()
        
        # Запуск валидации
        await validator.run_validation()
        
        # Генерация отчетов - ПРАВИЛЬНЫЙ вызов
        report_generator = ReportGenerator(config)  # ← Просто передаем config
        report_generator.generate_html_report()
        report_generator.generate_markdown_report()
        
        validator.close()
        
        logger.info("Процесс валидации завершен")
        
    except Exception as e:
        logger.error(f"Критическая ошибка: {e}")
        raise

if __name__ == "__main__":
    asyncio.run(main())
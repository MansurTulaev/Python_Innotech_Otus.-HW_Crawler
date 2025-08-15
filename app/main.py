import asyncio
from fastapi import FastAPI, BackgroundTasks
import aiohttp
from bs4 import BeautifulSoup
from datetime import datetime
import json
import os
from typing import List, Dict, Optional
import logging

app = FastAPI()
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Конфигурация
CRAWL_INTERVAL = 300  # 5 минут
BASE_URL = "https://news.ycombinator.com"
STORAGE_DIR = "data"
os.makedirs(STORAGE_DIR, exist_ok=True)

class Crawler:
    def __init__(self):
        self.session = None
        self.is_running = False

    async def start(self):
        """Запуск краулера в фоновом режиме"""
        self.is_running = True
        self.session = aiohttp.ClientSession()
        while self.is_running:
            try:
                await self.crawl_top_news()
            except Exception as e:
                logger.error(f"Crawler error: {e}")
            await asyncio.sleep(CRAWL_INTERVAL)

    async def stop(self):
        """Остановка краулера"""
        self.is_running = False
        if self.session:
            await self.session.close()

    async def fetch_page(self, url: str) -> Optional[str]:
        """Асинхронная загрузка страницы"""
        try:
            async with self.session.get(url) as response:
                if response.status == 200:
                    return await response.text()
                return None
        except Exception as e:
            logger.error(f"Error fetching {url}: {e}")
            return None

    async def crawl_top_news(self):
        """Парсинг топ новостей с главной страницы"""
        logger.info("Crawling top news...")
        html = await self.fetch_page(BASE_URL)
        if not html:
            return

        soup = BeautifulSoup(html, 'html.parser')
        news_items = soup.select('tr.athing')

        for item in news_items[:30]:  # Первые 30 новостей
            try:
                title_elem = item.select_one('td.title > a')
                if not title_elem:
                    continue

                news_id = item.get('id')
                title = title_elem.text
                url = title_elem.get('href', '')
                if url.startswith('item?'):
                    url = f"{BASE_URL}/{url}"

                # Получаем дополнительные данные (автор, очки и т.д.)
                next_row = item.find_next_sibling('tr')
                if not next_row:
                    continue

                score = next_row.select_one('.score')
                author = next_row.select_one('.hnuser')
                comments = next_row.select_one('a[href*="item?id="]')

                news_data = {
                    'id': news_id,
                    'title': title,
                    'url': url,
                    'score': score.text if score else '0 points',
                    'author': author.text if author else 'unknown',
                    'comments_count': comments.text.split()[0] if comments else '0 comments',
                    'timestamp': datetime.now().isoformat()
                }

                # Сохраняем новость
                await self.save_news(news_data)

                # Парсим страницу обсуждения, если есть комментарии
                if comments and 'comments' in comments.text.lower():
                    await self.crawl_comments(news_id, comments['href'])

            except Exception as e:
                logger.error(f"Error processing news item: {e}")

    async def crawl_comments(self, news_id: str, comments_url: str):
        """Парсинг страницы с комментариями"""
        if not comments_url.startswith('http'):
            comments_url = f"{BASE_URL}/{comments_url}"

        html = await self.fetch_page(comments_url)
        if not html:
            return

        soup = BeautifulSoup(html, 'html.parser')
        comments = soup.select('.comment-tree .comtr')

        links = set()
        for comment in comments:
            try:
                # Извлекаем все ссылки из комментария
                comment_links = comment.select('.comment a[href^="http"]')
                for link in comment_links:
                    href = link.get('href', '')
                    if href and not href.startswith(BASE_URL):
                        links.add(href)
            except Exception as e:
                logger.error(f"Error processing comment: {e}")

        # Сохраняем ссылки из комментариев
        if links:
            await self.save_comment_links(news_id, list(links))

    async def save_news(self, news_data: Dict):
        """Сохранение новости в JSON файл"""
        filename = os.path.join(STORAGE_DIR, f"news_{news_data['id']}.json")
        try:
            with open(filename, 'w', encoding='utf-8') as f:
                json.dump(news_data, f, ensure_ascii=False, indent=2)
            logger.info(f"Saved news: {news_data['title']}")
        except Exception as e:
            logger.error(f"Error saving news {news_data['id']}: {e}")

    async def save_comment_links(self, news_id: str, links: List[str]):
        """Сохранение ссылок из комментариев"""
        filename = os.path.join(STORAGE_DIR, f"links_{news_id}.json")
        try:
            data = {
                'news_id': news_id,
                'links': links,
                'timestamp': datetime.now().isoformat()
            }
            with open(filename, 'w', encoding='utf-8') as f:
                json.dump(data, f, ensure_ascii=False, indent=2)
            logger.info(f"Saved {len(links)} links for news {news_id}")
        except Exception as e:
            logger.error(f"Error saving links for news {news_id}: {e}")

crawler = Crawler()

@app.on_event("startup")
async def startup_event():
    """Запуск краулера при старте приложения"""
    asyncio.create_task(crawler.start())

@app.on_event("shutdown")
async def shutdown_event():
    """Остановка краулера при завершении работы приложения"""
    await crawler.stop()

@app.get("/")
async def root():
    return {"message": "Hacker News Crawler is running"}

@app.get("/status")
async def status():
    return {"status": "running" if crawler.is_running else "stopped"}

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
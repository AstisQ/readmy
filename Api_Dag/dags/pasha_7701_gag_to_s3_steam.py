"""
# 🎮 Steam & Dota 2 Analytics Pipeline

## 📌 Описание проекта

DAG выполняет автоматизированный сбор, анализ и экспорт аналитики Steam и Dota 2 профиля пользователя.

Pipeline получает данные из:
- Steam Web API
- OpenDota API

После чего выполняет:
- сбор информации о профиле
- анализ игровой активности
- анализ друзей
- Dota 2 аналитику
- экспорт данных в Parquet
- загрузку в S3

---

# ⚙️ Основной функционал

## 👤 Аналитика профиля Steam
Получение:
- SteamID
- имени пользователя
- страны
- даты создания аккаунта
- текущего игрового статуса
- URL профиля

---

## 👥 Анализ друзей
Pipeline:
- загружает список друзей
- получает расширенную информацию
- анализирует активность друзей
- определяет онлайн статус

---

# 🎮 Анализ игр Steam

Система анализирует:
- количество игр
- суммарное количество часов
- медиану и среднее время
- игры с достижениями
- самые популярные игры

---

# 🎯 Dota 2 Analytics

Используется OpenDota API.

## Анализируется:
- история матчей
- винрейт
- KDA
- популярные герои
- стиль игры

---

# 💾 Экспорт данных

Pipeline сохраняет результаты в Parquet и загружает в S3.

---

# 🔑 Environment Variables

```env
STEAM_API_KEY=your_api_key
STEAM_VANITY_NAME=your_profile
LOG_LEVEL=INFO
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.email import EmailOperator
from airflow.utils.dates import days_ago
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from datetime import datetime, timedelta
import logging
import io
import pandas as pd
import os
import json
import hashlib
import threading
import time
from collections import deque, Counter
from typing import Any
import requests
from dotenv import load_dotenv
from airflow.models import Variable

# Загружаем переменные окружения
load_dotenv()

# Настройка логирования
log = logging.getLogger(__name__)

# Отключаем предупреждения
import warnings
warnings.filterwarnings('ignore')

# Настройка pandas
pd.set_option('display.max_rows', None)
pd.set_option('display.max_columns', None)
pd.set_option('display.width', 200)

# STEAM API ФУНКЦИИ

def steam64_to_account_id(steam64: int) -> int:
    """Преобразование 64-битного Steam ID в ID аккаунта Dota 2"""
    return int(steam64) - 76561197960265728

# КЭШ И RATE LIMITER

CACHE: dict[str, tuple[Any, float]] = {}
CACHE_TTL = 60 * 10
CACHE_LOCK = threading.Lock()
MAX_CACHE_SIZE = 1000

def cache_get(key: str) -> Any | None:
    with CACHE_LOCK:
        item = CACHE.get(key)
        if not item:
            return None
        value, created_at = item
        if time.time() - created_at > CACHE_TTL:
            del CACHE[key]
            return None
        return value

def cache_set(key: str, value: Any) -> None:
    with CACHE_LOCK:
        if len(CACHE) >= MAX_CACHE_SIZE:
            oldest_key = min(CACHE.items(), key=lambda x: x[1][1])[0]
            del CACHE[oldest_key]
        CACHE[key] = (value, time.time())

def make_cache_key(url: str, params: dict[str, Any]) -> str:
    safe_params = {k: v for k, v in params.items() if k != "key"}
    raw = json.dumps({"url": url, "params": safe_params}, sort_keys=True)
    return hashlib.md5(raw.encode("utf-8")).hexdigest()


class RateLimitError(Exception):
    pass

class RateLimiter:
    def __init__(self, max_calls: int = 1, per_seconds: int = 1):
        self.max_calls = max_calls
        self.per_seconds = per_seconds
        self.calls: deque[float] = deque()
        self.lock = threading.Lock()

    def allow(self) -> bool:
        with self.lock:
            now = time.time()
            while self.calls and now - self.calls[0] > self.per_seconds:
                self.calls.popleft()
            if len(self.calls) >= self.max_calls:
                return False
            self.calls.append(now)
            return True

    def check_or_raise(self) -> None:
        if not self.allow():
            wait_time = self.get_wait_time()
            raise RateLimitError(f"Too many requests. Wait {wait_time:.1f} seconds")
    
    def get_wait_time(self) -> float:
        with self.lock:
            if not self.calls:
                return 0.0
            now = time.time()
            oldest = self.calls[0]
            time_since_oldest = now - oldest
            if time_since_oldest >= self.per_seconds:
                return 0.0
            return self.per_seconds - time_since_oldest

# STEAM API КЛИЕНТ

class SteamAPIError(Exception):
    pass

class SteamAPIClient:
    BASE_URL = "https://api.steampowered.com"
    
    def __init__(self, api_key: str, max_requests_per_second: int = 1):
        self.api_key = api_key
        self.rate_limiter = RateLimiter(max_calls=max_requests_per_second, per_seconds=1)
        self.session = requests.Session()
        self.session.headers.update({"User-Agent": "SteamAPIClient/1.0"})

    def _request(self, method: str, params: dict | None = None, use_cache: bool = True) -> dict:
        url = f"{self.BASE_URL}/{method}/"
        params = params or {}
        params["key"] = self.api_key
        
        cache_key = make_cache_key(url, params) if use_cache else None
        if use_cache and cache_key:
            cached = cache_get(cache_key)
            if cached:
                return cached
        
        self.rate_limiter.check_or_raise()
        
        try:
            response = self.session.get(url, params=params, timeout=30)
            response.raise_for_status()
            data = response.json()
        except requests.exceptions.RequestException as e:
            raise SteamAPIError(f"Request failed: {e}")
        except json.JSONDecodeError as e:
            raise SteamAPIError(f"Invalid JSON response: {e}")
        
        if use_cache and cache_key:
            cache_set(cache_key, data)
        
        return data
    
    def resolve_vanity_url(self, vanity_name: str) -> int:
        result = self._request("ISteamUser/ResolveVanityURL/v0001", {"vanityurl": vanity_name})
        if result["response"]["success"] == 1:
            return int(result["response"]["steamid"])
        else:
            raise SteamAPIError(f"Profile not found: {vanity_name}")
    
    def get_player_summaries(self, steam_ids: list) -> dict:
        ids = ",".join(str(sid) for sid in steam_ids)
        return self._request("ISteamUser/GetPlayerSummaries/v0002", {"steamids": ids})
    
    def get_friends_list(self, steam_id: int, relationship: str = "friend") -> dict:
        return self._request(
            "ISteamUser/GetFriendList/v0001",
            {"steamid": str(steam_id), "relationship": relationship}
        )
    
    def get_owned_games(self, steam_id: int, include_appinfo: bool = True) -> dict:
        return self._request(
            "IPlayerService/GetOwnedGames/v0001",
            {
                "steamid": str(steam_id),
                "include_appinfo": include_appinfo,
                "include_played_free_games": True,
            }
        )

# ФУНКЦИИ DOTA 2

def get_heroes_map():
    """Получение карты героев Dota 2"""
    url = "https://api.opendota.com/api/heroes"
    response = requests.get(url)
    if response.status_code != 200:
        log.error("Heroes API error")
        return {}
    heroes = response.json()
    return {h["id"]: h["localized_name"] for h in heroes}

def get_dota_match_history(account_id):
    """Получение истории матчей Dota 2"""
    url = f"https://api.opendota.com/api/players/{account_id}/matches"
    response = requests.get(url)
    log.info(f"OpenDota status: {response.status_code}")
    
    if response.status_code != 200:
        log.error("OpenDota error")
        return []
    
    try:
        raw_matches = response.json()
        matches = []
        for match in raw_matches[:100]:
            matches.append({
                "match_id": match.get("match_id"),
                "hero_id": match.get("hero_id"),
                "kills": match.get("kills", 0),
                "deaths": match.get("deaths", 0),
                "assists": match.get("assists", 0),
                "duration_min": round(match.get("duration", 0) / 60, 2),
                "radiant_win": match.get("radiant_win"),
                "player_slot": match.get("player_slot", 0),
                "start_time": match.get("start_time")
            })
        return matches
    except Exception as e:
        log.error(f"JSON error: {e}")
        return []


def analyze_playstyle(matches):
    """Анализ стиля игры игрока"""
    total = len(matches)
    if total == 0:
        return []
    
    wins = 0
    for match in matches:
        player_slot = match.get("player_slot", 0)
        is_radiant = player_slot < 128
        match_winner_radiant = match.get("radiant_win", False)
        if (is_radiant and match_winner_radiant) or (not is_radiant and not match_winner_radiant):
            wins += 1
    
    durations = [m["duration_min"] for m in matches if m.get("duration_min")]
    
    return [
        {"metric": "total_matches", "value": total},
        {"metric": "wins", "value": wins},
        {"metric": "losses", "value": total - wins},
        {"metric": "winrate", "value": round(wins / total * 100, 2) if total > 0 else 0},
        {"metric": "avg_duration", "value": round(sum(durations) / len(durations), 2) if durations else 0},
    ]


def advanced_game_stats(df):
    """Расширенная статистика игр"""
    if df.empty:
        return {}
    
    stats = {
        'total_games': len(df),
        'total_hours': df['hours'].sum(),
        'avg_hours': df['hours'].mean(),
        'median_hours': df['hours'].median(),
        'games_over_100h': len(df[df['hours'] > 100]),
        'games_over_500h': len(df[df['hours'] > 500]),
        'achievements_percent': (len(df[df['has_achievements'] == True]) / len(df) * 100) if len(df) > 0 else 0,
    }
    
    return stats

# ОСНОВНАЯ ФУНКЦИЯ DAG

def api_download(**context):
    """Основная функция для загрузки данных Steam и выгрузки в S3"""
    
    is_history = False
    start_date = None
    end_date = None
    ds = context.get('ds', datetime.now().strftime('%Y-%m-%d'))
    
    if is_history:
        filename = f"api/weather_temp_rain_config/moscow_history_{start_date}_{end_date}.parquet"
    else:
        filename = f"api_steam_statistics/steam_{ds}.parquet"
    
    log.info("=" * 60)
    log.info("Steam API Client - Loading data to S3 (Parquet)")
    log.info("=" * 60)

    API_KEY = Variable.get("STEAM_API_KEY")
    VANITY_NAME = Variable.get("STEAM_VANITY_NAME", "Astikson")
    
    if not API_KEY:
        error_msg = "STEAM_API_KEY not found in environment!"
        log.error(error_msg)
        context['ti'].xcom_push(key='status', value='failed')
        raise ValueError(error_msg)
    
    log.info(f"Searching profile: https://steamcommunity.com/id/{VANITY_NAME}")
    
    client = SteamAPIClient(API_KEY, max_requests_per_second=0.5)
    hook = S3Hook(aws_conn_id="minios3_conn")
    bucket_name = "prod"
    
    try:
        # Получение Steam ID
        steam_id = client.resolve_vanity_url(VANITY_NAME)
        log.info(f"SteamID found: {steam_id}")
        time.sleep(1)
        
        # ID аккаунта для Dota 2
        account_id = steam64_to_account_id(steam_id)
        log.info(f"Account ID: {account_id}")
        
        # Карта героев
        heroes_map = get_heroes_map()
        log.info(f"Heroes loaded: {len(heroes_map)}")
        
        # Информация об игроке
        player_data = client.get_player_summaries([steam_id])
        player_info = {}
        if "response" in player_data and "players" in player_data["response"]:
            players = player_data["response"]["players"]
            if players:
                player = players[0]
                player_info = {
                    'steam_id': player.get('steamid', ''),
                    'name': player.get('personaname', ''),
                    'country': player.get('loccountrycode', ''),
                }
                log.info(f"Player name: {player_info.get('name', 'Unknown')}")
        
        time.sleep(1)
        
        # Список друзей
        friends_data = client.get_friends_list(steam_id)
        friends = friends_data.get('friendslist', {}).get('friends', [])
        log.info(f"Friends found: {len(friends)}")
        
        friends_list = []
        for friend in friends[:50]:
            friends_list.append({
                'steam_id': friend.get('steamid'),
                'friend_since': datetime.fromtimestamp(int(friend.get('friend_since', 0))).strftime('%Y-%m-%d %H:%M:%S') if friend.get('friend_since') else ''
            })
        
        time.sleep(1)
        
        # Список игр
        games_data = client.get_owned_games(steam_id)
        games_list = []
        if "response" in games_data:
            game_count = games_data["response"].get("game_count", 0)
            log.info(f"Games in API response: {game_count}")
            
            if game_count > 0 and "games" in games_data["response"]:
                for game in games_data["response"]["games"]:
                    game_name = game.get('name', f"Game_{game.get('appid')}")
                    if game.get('appid') == 570:
                        game_name = "Dota 2"
                    
                    games_list.append({
                        'app_id': game.get('appid'),
                        'name': game_name,
                        'hours': round(game.get('playtime_forever', 0) / 60, 2),
                        'has_achievements': game.get('has_achievements', False),
                    })
        
        # Dota 2 матчи
        matches = get_dota_match_history(account_id)
        log.info(f"Matches loaded: {len(matches)}")
        
        # Создаём DataFrame
        all_data = {
            'profile_name': VANITY_NAME,
            'steam_id': steam_id,
            'player_name': player_info.get('name', ''),
            'player_country': player_info.get('country', ''),
            'friends_count': len(friends_list),
            'games_count': len(games_list),
            'matches_count': len(matches),
            'total_hours': sum(g['hours'] for g in games_list) if games_list else 0,
            'collection_date': datetime.now().isoformat(),
            'business_date': ds,
        }
        
        if games_list:
            df_games = pd.DataFrame(games_list)
            game_stats = advanced_game_stats(df_games)
            all_data.update(game_stats)
        
        if matches:
            playstyle_stats = analyze_playstyle(matches)
            for stat in playstyle_stats:
                all_data[stat['metric']] = stat['value']
        
        df = pd.DataFrame([all_data])
        
        # Сохраняю в S3
        if not df.empty:
            buffer = io.BytesIO()
            df.to_parquet(buffer, index=False)
            buffer.seek(0)
            hook.load_bytes(
                bytes_data=buffer.read(),
                key=filename,
                bucket_name=bucket_name,
                replace=True,
            )
            log.info(f"Uploaded to S3: {bucket_name}/{filename}")
            
            # Уведомление Email
            context['ti'].xcom_push(key='status', value='success')
            context['ti'].xcom_push(key='total_records', value=len(df))
            context['ti'].xcom_push(key='s3_path', value=filename)
            context['ti'].xcom_push(key='games_count', value=len(games_list))
            context['ti'].xcom_push(key='matches_count', value=len(matches))
            context['ti'].xcom_push(key='friends_count', value=len(friends_list))
            context['ti'].xcom_push(key='business_date', value=ds)
        
        log.info("=" * 60)
        log.info("FINAL STATISTICS")
        log.info("=" * 60)
        log.info(f"Profile: {VANITY_NAME}")
        log.info(f"Games: {len(games_list)}")
        log.info(f"Friends: {len(friends_list)}")
        log.info(f"Dota 2 matches: {len(matches)}")
        log.info("=" * 60)
        
        return filename
        
    except Exception as e:
        log.error(f"Error: {e}")
        context['ti'].xcom_push(key='status', value='error')
        raise

# НАСТРОЙКА DAG

default_args = {
    "owner": "pasha_7701",
    "start_date": days_ago(7),
    "retries": 2,
}

dag = DAG(
    dag_id="pasha_0071__API_to_S3__Steam_statistics",
    default_args=default_args,
    schedule_interval="0 10 * * *",
    catchup=True,
    description="Steam API to S3",
    tags=["steam", "statistics", "dota", "api", "s3"],
)

upload_api_to_s3 = PythonOperator(
    task_id="upload",
    python_callable=api_download,
    dag=dag
)

email = EmailOperator(
    task_id="send_email",
    to="Pav56934761@ya.ru",
    subject="Steam Pipeline {{ ds }}",
    html_content="""
    <h3>Steam Pipeline</h3>
    <p><b>Date:</b> {{ ds }}</p>
    <p><b>Status:</b> {{ ti.xcom_pull(key='status') }}</p>
    <p><b>Records:</b> {{ ti.xcom_pull(key='total_records') }}</p>
    <p><b>S3 Path:</b> {{ ti.xcom_pull(key='s3_path') }}</p>
    """,
    conn_id="smtp_halltape_yandex",
    dag=dag,
)

upload_api_to_s3 >> email

dag.doc_md = __doc__
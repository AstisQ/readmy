# ДОКУМЕНТАЦИЯ DAG

dag_doc = """
# Steam API → Parquet → SILO

## 1. Назначение

DAG предназначен для ежедневного получения данных пользователя
из Steam Web API и сохранения результатов в объектное хранилище SILO
в формате Parquet.

Загрузка выполняется в Raw Layer без сложной трансформации данных.

## 2. Источники данных

Источник: Steam Web API.

Получаем два набора данных:

- **Профиль пользователя** — имя, SteamID, ссылка на профиль,
  аватар и время последнего выхода.
- **Библиотека игр** — идентификатор игры, название,
  общее игровое время и игровое время за последние две недели.

## 3. Архитектура загрузки

1. Airflow запускает DAG по расписанию.
2. Выполняется запрос к Steam Web API для получения профиля.
3. Выполняется запрос к Steam Web API для получения библиотеки игр.
4. Полученные JSON-ответы преобразуются в Pandas DataFrame.
5. Выполняются проверки качества данных.
6. Добавляются метаданные снимка.
7. Данные преобразуются в формат Parquet.
8. Parquet-файлы загружаются в SILO через S3Hook.

Задачи получения профиля и библиотеки игр независимы
и могут выполняться параллельно.

## 4. Проверки качества данных (Data Quality)

### Профиль пользователя
- Проверка наличия полученного профиля.
- Проверка заполненности имени пользователя.

### Библиотека игр
- Проверка структуры ответа Steam API.
- Проверка наличия обязательных полей appid и name.
- Проверка заполненности идентификаторов и названий игр.
- Проверка отсутствия дубликатов appid.
- Проверка числового формата игрового времени.
- Проверка отсутствия отрицательного игрового времени.
- Сравнение количества полученных игр с количеством,
  заявленным Steam API.

При обнаружении критических ошибок задача завершается
с ошибкой AirflowException.

## 5. Метаданные снимка

В каждый набор данных добавляются:

- **steam_id** — идентификатор пользователя Steam.
- **snapshot_ts** — фактическое время получения данных в UTC.
- **business_date** — бизнес-дата, определяемая по началу
  интервала выполнения DAG в часовом поясе Europe/Moscow.

## 6. Хранение данных

Хранилище: SILO (S3-compatible Object Storage).

Bucket: `steam`

Структура объектов:

```text
steam/
└── raw/
    ├── profile/
    │   └── business_date=YYYY-MM-DD/
    │       └── profile.parquet
    │
    └── games/
        └── business_date=YYYY-MM-DD/
            └── games.parquet
```

Формат хранения: Apache Parquet.

Повторная загрузка объекта с тем же ключом
перезаписывает существующий файл.

## 7. Надёжность выполнения

- HTTP-запросы используют автоматические повторные попытки.
- Обрабатываются сетевые ошибки и HTTP-ошибки.
- Для HTTP-запросов установлено ограничение времени ожидания.
- При ошибке выполнения Airflow повторяет задачу
  до двух раз с интервалом 5 минут.
- События выполнения и ошибки записываются в логи Airflow.

## 8. Расписание

- Периодичность: ежедневно.
- Время запуска: 03:00.
- Часовой пояс: Europe/Moscow.
- Catchup: отключён.
- Максимальное количество одновременных запусков DAG: 1.

## 9. Результат

В SILO ежедневно формируются два Parquet-файла:

- Снимок профиля Steam.
- Снимок библиотеки игр Steam.

Данные сохраняются в Raw Layer и могут использоваться
для последующей обработки и построения аналитических витрин.
"""

# 0. ИМПОРТ БИБЛИОТЕК


import os  # Работа с переменными окружения. Используем для получения Steam API Key.
import io  # Создание файловых потоков в оперативной памяти. Используем для Parquet.
import time  # Измерение времени выполнения запросов.
import logging  # Запись сообщений о работе DAG в логи Airflow.
from datetime import (
    datetime,
    timezone,
)  # Работа с датой, временем и часовым поясом UTC.

import pendulum  # Работа с датами и часовыми поясами, настройка расписания DAG.
import pandas as pd  # Работа с табличными данными и создание DataFrame.
import requests  # Отправка HTTP-запросов к Steam API.

from requests.adapters import HTTPAdapter  # Адаптер для настройки HTTP-соединений.
from urllib3.util.retry import Retry  # Настройка автоматических повторных запросов.

from airflow import DAG  # Основной объект Airflow — описание рабочего процесса.
from airflow.exceptions import (
    AirflowException,
)  # Ошибка Airflow для остановки задачи при проблемах.
from airflow.operators.python import (
    PythonOperator,
)  # Оператор для запуска Python-функций как задач Airflow.
from airflow.providers.amazon.aws.hooks.s3 import (
    S3Hook,
)  # Инструмент Airflow для работы с S3-хранилищем.

# ==========================================
# 1. НАСТРОЙКИ ПРОЕКТА
# ==========================================

# SteamID пользователя, данные которого будем получать.
STEAM_ID = "76561199099961490"

# Получаем API Key из переменных окружения.
# Сам секретный ключ не записываем непосредственно в DAG.
API_KEY = os.getenv("STEAM_API_KEY")

# Проверяем наличие API Key.
# Если ключ не передан в окружение Airflow, останавливаем загрузку.
if not API_KEY:
    raise ValueError("Не задана переменная окружения STEAM_API_KEY.")

# Базовый адрес Steam API.
# К нему будут добавляться адреса конкретных методов API.
BASE_URL = "https://api.steampowered.com"

# Ограничение времени ожидания HTTP-запроса:
# 5 секунд — установка соединения;
# 20 секунд — ожидание ответа от сервера.
TIMEOUT = (5, 20)

# Часовой пояс для определения бизнес-даты.
MOSCOW_TZ = "Europe/Moscow"

# ID подключения к S3, заранее настроенного в Airflow.
# В подключении должны быть указаны параметры доступа к SILO.
S3_CONN_ID = "minios3_conn"

# Название бакета, в который будем загружать данные.
S3_BUCKET = "steam"

# Создаём логгер для записи сообщений о работе Steam API и загрузок.
logger = logging.getLogger("steam_statistics")


# ==========================================
# 2. НАСТРОЙКА HTTP-СЕССИИ
# ==========================================

# Настраиваем стратегию повторных запросов при временных ошибках.
retry_strategy = Retry(
    # Общее количество повторных попыток после первоначального запроса.
    total=3,
    # Количество повторов при ошибках установки соединения.
    connect=3,
    # Количество повторов при ошибках чтения ответа.
    read=3,
    # Количество повторов при HTTP-ошибках.
    status=3,
    # Коэффициент увеличения паузы между повторными запросами.
    # Позволяет не отправлять запросы слишком часто.
    backoff_factor=1,
    # HTTP-статусы, при которых нужно повторить запрос.
    # 429 — превышен лимит запросов.
    # 500 — внутренняя ошибка сервера.
    # 502 — некорректный ответ шлюза.
    # 503 — сервис временно недоступен.
    # 504 — превышено время ожидания ответа шлюза.
    status_forcelist=[429, 500, 502, 503, 504],
    # Повторные запросы разрешены только для GET.
    # GET используется для получения данных из Steam.
    allowed_methods=["GET"],
    # Если сервер передал заголовок Retry-After,
    # учитываем указанное в нём время ожидания.
    respect_retry_after_header=True,
    # Не выбрасываем исключение автоматически после последней попытки.
    # Последний ответ проверим самостоятельно через raise_for_status().
    raise_on_status=False,
)

# Создаём HTTP-адаптер с настроенной стратегией повторных запросов.
adapter = HTTPAdapter(max_retries=retry_strategy)

# Создаём общую HTTP-сессию для отправки запросов.
session = requests.Session()

# Подключаем настроенный адаптер для HTTPS-соединений.
session.mount("https://", adapter)

# Подключаем настроенный адаптер для HTTP-соединений.
session.mount("http://", adapter)


# ==========================================
# 3. ФУНКЦИЯ ЗАПРОСА К STEAM API
# ==========================================


# Универсальная функция для получения данных из Steam API.
# endpoint — название метода API.
# params — параметры, которые передаются вместе с запросом.
def steam_get(endpoint, params):

    # Формируем полный адрес запроса из базового URL и метода API.
    url = f"{BASE_URL}/{endpoint}"

    # Запоминаем время начала запроса для последующего измерения длительности.
    start_time = time.perf_counter()

    # Изначально ответа от сервера ещё нет.
    # Переменная нужна для безопасной обработки HTTP-ошибок.
    response = None

    try:

        # Записываем в лог название метода API, который вызываем.
        logger.info("Отправляем запрос: %s", endpoint)

        # Отправляем GET-запрос к Steam API.
        response = session.get(
            url,  # Адрес запроса.
            params=params,  # Параметры запроса.
            timeout=TIMEOUT,  # Ограничение времени ожидания.
        )

        # Проверяем HTTP-статус ответа.
        # Если сервер вернул ошибочный статус, возникает исключение.
        response.raise_for_status()

        # Преобразуем полученный JSON-ответ в Python-объект.
        # В нашем случае ожидаем словарь (dict).
        data = response.json()

        # Проверяем, что ответ имеет ожидаемый тип данных — словарь.
        if not isinstance(data, dict):
            raise AirflowException("Steam вернул данные в неожиданном формате.")

        # Проверяем, что полученный словарь не пустой.
        if not data:
            raise AirflowException("Steam вернул пустой ответ.")

        # Записываем в лог информацию об успешном запросе и HTTP-статусе.
        logger.info("Запрос выполнен успешно. HTTP: %s", response.status_code)

        # Возвращаем полученные данные функции, которая вызвала steam_get().
        return data

    # Обработка ситуации, когда сервер не ответил за отведённое время.
    except requests.exceptions.Timeout as error:

        raise AirflowException("Steam API не ответил вовремя.") from error

    # Обработка ошибки установки сетевого соединения со Steam.
    except requests.exceptions.ConnectionError as error:

        raise AirflowException("Нет соединения со Steam API.") from error

    # Обработка HTTP-ошибок, например 403, 404 или 500.
    except requests.exceptions.HTTPError as error:

        # Получаем HTTP-статус из ответа.
        # Если ответа нет, указываем, что статус неизвестен.
        status_code = response.status_code if response is not None else "неизвестен"

        raise AirflowException(f"Ошибка Steam API: HTTP {status_code}.") from error

    # Обработка ошибок при преобразовании ответа в JSON.
    except ValueError as error:

        raise AirflowException("Не удалось обработать JSON-ответ Steam.") from error

    # Обработка остальных ошибок библиотеки Requests.
    except requests.exceptions.RequestException as error:

        raise AirflowException("Ошибка при запросе к Steam API.") from error

    finally:

        # Блок finally выполняется и при успехе, и при ошибке.
        # Вычисляем фактическую продолжительность запроса.
        elapsed = time.perf_counter() - start_time

        # Записываем в лог время выполнения запроса в секундах.
        # %.2f — вывод числа с двумя знаками после запятой.
        logger.info("Время выполнения %s: %.2f сек.", endpoint, elapsed)


# ==========================================
# 4. ПОДГОТОВКА ДАТ И МЕТАДАННЫХ
# ==========================================


# Формируем даты, которые будут записаны в Parquet.
# context — контекст текущего запуска задачи Airflow.
def get_snapshot_metadata(context):

    # Получаем начало интервала запуска DAG.
    # Переводим дату в московский часовой пояс.
    # Оставляем только календарную дату в формате YYYY-MM-DD.
    business_date = (
        context["data_interval_start"].in_timezone(MOSCOW_TZ).date().isoformat()
    )

    # Получаем фактическое время формирования снимка.
    # timezone.utc означает, что время сохраняется в UTC.
    snapshot_ts = datetime.now(timezone.utc).isoformat()

    # Возвращаем обе даты:
    # business_date — дата, к которой относим снимок;
    # snapshot_ts — фактическое время получения данных.
    return business_date, snapshot_ts


# ==========================================
# 5. СОХРАНЕНИЕ PARQUET В SILO
# ==========================================


# Универсальная функция сохранения DataFrame в SILO.
# df — таблица Pandas с данными.
# key — путь и название Parquet-файла внутри бакета.
def save_parquet(df, key):

    # Создаём буфер в оперативной памяти.
    # Это позволяет сформировать файл без промежуточного сохранения на диск.
    buffer = io.BytesIO()

    # Преобразуем DataFrame в формат Parquet.
    df.to_parquet(
        buffer,  # Записываем файл в оперативную память.
        engine="pyarrow",  # Используем библиотеку PyArrow.
        index=False,  # Не сохраняем технический индекс Pandas.
    )

    # Перемещаем указатель буфера в начало.
    # Это необходимо для корректного чтения всего содержимого файла.
    buffer.seek(0)

    # Создаём подключение к S3 через настройки Airflow.
    s3_hook = S3Hook(aws_conn_id=S3_CONN_ID)

    # Загружаем сформированный Parquet-файл в SILO.
    s3_hook.load_bytes(
        bytes_data=buffer.getvalue(),  # Получаем содержимое файла в виде байтов.
        key=key,  # Путь и имя файла в бакете.
        bucket_name=S3_BUCKET,  # Название бакета.
        replace=True,  # Заменяем объект, если такой ключ уже существует.
    )

    # Записываем в лог полный путь загруженного файла.
    logger.info("Файл успешно загружен в SILO: s3://%s/%s", S3_BUCKET, key)


# ==========================================
# 6. ПОЛУЧЕНИЕ И СОХРАНЕНИЕ ПРОФИЛЯ
# ==========================================


# Функция получает профиль Steam и сохраняет его в SILO.
# **context позволяет Airflow передать контекст выполнения задачи.
def extract_profile(**context):

    # Получаем бизнес-дату и фактическое время снимка.
    business_date, snapshot_ts = get_snapshot_metadata(context)

    # Вызываем Steam API для получения информации о профиле.
    profile_data = steam_get(
        "ISteamUser/GetPlayerSummaries/v2/",  # Метод получения профиля.
        {
            "key": API_KEY,  # API Key для авторизации.
            "steamids": STEAM_ID,  # SteamID пользователя.
        },
    )

    # Извлекаем список профилей из ответа Steam.
    # Если response или players отсутствуют, используем пустые значения.
    players = profile_data.get("response", {}).get("players", [])

    # Проверяем, что Steam вернул хотя бы один профиль.
    if not players:

        raise AirflowException("Steam не вернул профиль. Проверь SteamID.")

    # Берём первый профиль из списка.
    profile = players[0]

    # Преобразуем данные профиля в DataFrame.
    # Список содержит один словарь, поэтому таблица будет состоять из одной строки.
    profile_df = pd.DataFrame(
        [
            {
                "steam_id": STEAM_ID,  # Идентификатор пользователя.
                "personaname": profile.get(
                    "personaname"
                ),  # Отображаемое имя пользователя.
                "profileurl": profile.get("profileurl"),  # Ссылка на профиль.
                "avatarfull": profile.get("avatarfull"),  # Ссылка на полный аватар.
                "lastlogoff": profile.get(
                    "lastlogoff"
                ),  # Unix timestamp последнего выхода.
                "snapshot_ts": snapshot_ts,  # Фактическое время получения данных.
                "business_date": business_date,  # Бизнес-дата снимка.
            }
        ]
    )

    # Проверяем, что имя пользователя присутствует.
    # isna() проверяет пропущенные значения, any() — есть ли хотя бы одно такое значение.
    if profile_df["personaname"].isna().any():

        raise AirflowException("В профиле отсутствует имя пользователя.")

    # Выводим имя полученного пользователя в лог.
    # iloc[0] обращается к первой строке DataFrame.
    logger.info("Профиль получен: %s", profile_df.iloc[0]["personaname"])

    # Формируем путь для сохранения профиля.
    # В пути используется бизнес-дата, чтобы разделять снимки по датам.
    key = f"raw/profile/business_date={business_date}/" f"profile.parquet"

    # Передаём таблицу и путь в функцию сохранения Parquet в SILO.
    save_parquet(profile_df, key)


# ==========================================
# 7. ПОЛУЧЕНИЕ БИБЛИОТЕКИ ИГР
# ==========================================


# Функция получает библиотеку игр пользователя,
# выполняет проверки данных и сохраняет результат в SILO.
def extract_games(**context):

    # Получаем бизнес-дату и фактическое время снимка.
    business_date, snapshot_ts = get_snapshot_metadata(context)

    # Вызываем Steam API для получения библиотеки игр.
    games_data = steam_get(
        "IPlayerService/GetOwnedGames/v1/",  # Метод получения списка игр.
        {
            "key": API_KEY,  # API Key для авторизации.
            "steamid": STEAM_ID,  # SteamID пользователя.
            "include_appinfo": 1,  # Запрашиваем названия и информацию об играх.
            "include_played_free_games": 1,  # Включаем бесплатные игры, в которые играли.
            "format": "json",  # Формат ответа — JSON.
        },
    )

    # Извлекаем основной словарь с информацией о библиотеке.
    games_response = games_data.get("response")

    # Проверяем, что response является словарём.
    if not isinstance(games_response, dict):

        raise AirflowException("Steam вернул неправильную структуру ответа с играми.")

    # Получаем количество игр, указанное самим Steam.
    # Если поле отсутствует, используем значение 0.
    library_game_count = games_response.get("game_count", 0)

    # Получаем список игр из ответа Steam.
    # Если поле отсутствует, используем пустой список.
    games = games_response.get("games", [])

    # Проверяем, что games действительно является списком.
    if not isinstance(games, list):

        raise AirflowException("Steam вернул некорректный список игр.")

    # Проверяем, что список игр не пустой.
    # Это защищает от случайной загрузки пустого снимка поверх существующего.
    if not games:

        raise AirflowException(
            "Steam не вернул игры. Проверь настройки приватности библиотеки."
        )

    # Преобразуем список игр в табличный формат Pandas.
    # Каждая игра становится отдельной строкой.
    games_df = pd.DataFrame(games)

    # Записываем в лог количество полученных строк.
    logger.info("Получено игр из Steam API: %s", len(games_df))

    # Проверка обязательных столбцов

    # Определяем столбцы, которые обязательно должны быть в таблице.
    required_columns = ["appid", "name"]

    # Формируем список отсутствующих обязательных столбцов.
    # Проходим по required_columns и проверяем наличие каждого столбца в DataFrame.
    missing_columns = [
        column for column in required_columns if column not in games_df.columns
    ]

    # Если отсутствует хотя бы один обязательный столбец, останавливаем задачу.
    if missing_columns:

        raise AirflowException(f"Отсутствуют обязательные столбцы: {missing_columns}")

    # Проверка appid и названий

    # Проверяем, что у каждой игры есть идентификатор appid.
    if games_df["appid"].isna().any():

        raise AirflowException("Обнаружены игры без appid.")

    # Проверяем, что у каждой игры есть название.
    if games_df["name"].isna().any():

        raise AirflowException("Обнаружены игры без названия.")

    # Проверяем названия на пустые строки и пробелы.
    # astype(str) приводит значения к строковому типу.
    # str.strip() удаляет пробелы по краям.
    # eq("") проверяет, осталась ли пустая строка.
    if games_df["name"].astype(str).str.strip().eq("").any():

        raise AirflowException("Обнаружены пустые названия игр.")

    # Проверка дубликатов

    # Проверяем повторяющиеся appid.
    # duplicated() помечает дубликаты, sum() считает их количество.
    duplicate_count = games_df["appid"].duplicated().sum()

    # Если найдены повторяющиеся идентификаторы игр, останавливаем задачу.
    if duplicate_count > 0:

        raise AirflowException(f"Обнаружены дубликаты appid: {duplicate_count}.")

    # Проверка игрового времени

    # Перебираем два столбца с игровым временем:
    # playtime_forever — общее время игры в минутах;
    # playtime_2weeks — время игры за последние две недели в минутах.
    for column in ["playtime_forever", "playtime_2weeks"]:

        # Если столбец отсутствует, создаём его и заполняем нулями.
        if column not in games_df.columns:

            games_df[column] = 0

        # Пытаемся преобразовать значения столбца в числа.
        # errors="coerce" заменяет значения, которые нельзя преобразовать, на NaN.
        numeric_values = pd.to_numeric(games_df[column], errors="coerce")

        # Проверяем, есть ли нечисловые значения.
        # notna() — исходное значение не пустое.
        # numeric_values.isna() — после преобразования получилось пустое значение.
        # Вместе эти условия находят, например, текст вместо числа.
        invalid_values = games_df[column].notna() & numeric_values.isna()

        # Если найдены некорректные значения, останавливаем задачу.
        if invalid_values.any():

            raise AirflowException(f"Некорректные значения в столбце {column}.")

        # Проверяем, что игровое время не имеет отрицательных значений.
        # dropna() исключает пустые значения из проверки.
        if (numeric_values.dropna() < 0).any():

            raise AirflowException(f"Обнаружено отрицательное время в {column}.")

        # Заменяем пропущенные значения на 0.
        # Результат записываем обратно в исходный столбец DataFrame.
        games_df[column] = numeric_values.fillna(0)

    # Проверка даты последнего запуска

    # Если Steam не вернул столбец rtime_last_played,
    # создаём его с пустыми значениями.
    if "rtime_last_played" not in games_df.columns:

        games_df["rtime_last_played"] = pd.NA

    # Преобразуем дату последнего запуска в числовой формат.
    # Steam передаёт это значение как Unix timestamp.
    # Некорректные значения превращаются в NaN.
    games_df["rtime_last_played"] = pd.to_numeric(
        games_df["rtime_last_played"], errors="coerce"
    )

    # Сравнение количества игр

    # Сравниваем количество игр, заявленное Steam,
    # с фактическим количеством строк в нашем DataFrame.
    if library_game_count != len(games_df):

        # Если значения не совпадают, записываем предупреждение в лог.
        # Задача продолжает выполняться.
        logger.warning(
            "Количество игр не совпадает. Steam: %s | Получено: %s",
            library_game_count,
            len(games_df),
        )

    else:

        # Если количество совпадает, записываем успешную проверку.
        logger.info("Количество игр совпадает: %s", library_game_count)

    # Добавление метаданных

    # Добавляем SteamID пользователя в каждую строку таблицы.
    games_df["steam_id"] = STEAM_ID

    # Добавляем фактическое время получения снимка в каждую строку.
    games_df["snapshot_ts"] = snapshot_ts

    # Добавляем бизнес-дату снимка в каждую строку.
    games_df["business_date"] = business_date

    # Загрузка в SILO

    # Формируем путь и имя Parquet-файла в бакете.
    # Данные будут сгруппированы по бизнес-дате.
    key = f"raw/games/business_date={business_date}/" f"games.parquet"

    # Сохраняем таблицу игр в формате Parquet в SILO.
    save_parquet(games_df, key)

    # Записываем в лог сообщение об успешном завершении загрузки.
    # Дополнительно указываем количество сохранённых игр.
    logger.info("Получение и сохранение библиотеки завершено. Игр: %s", len(games_df))


# ==========================================
# 8. НАСТРОЙКИ AIRFLOW DAG
# ==========================================

# Общие настройки задач DAG.
default_args = {
    # Указываем владельца задач.
    "owner": "data_engineering",
    # Количество повторных попыток при ошибке.
    # После первоначального запуска Airflow сможет повторить задачу ещё 2 раза.
    "retries": 2,
    # Время ожидания перед повторной попыткой — 5 минут.
    "retry_delay": pendulum.duration(minutes=5),
}


# Создаём DAG — описание всего рабочего процесса.
# Все задачи внутри блока with будут относиться к этому DAG.
with DAG(
    # Уникальный идентификатор DAG в Airflow.
    dag_id="pasha_0071_api_to_SILO_git",
    # Описание назначения DAG.
    description="Steam API → Parquet → SILO",
    doc_md=dag_doc,
    # Подключаем общие настройки задач.
    default_args=default_args,
    # Расписание запуска: каждый день в 03:00.
    # Формат cron: минута, час, день месяца, месяц, день недели.
    schedule="0 3 * * *",
    # Дата начала расписания DAG и часовой пояс Москва.
    start_date=pendulum.datetime(2026, 12, 27, tz=MOSCOW_TZ),
    # Отключаем автоматический запуск пропущенных интервалов.
    catchup=False,
    # Разрешаем только один активный запуск DAG одновременно.
    max_active_runs=1,
    # Теги для поиска и фильтрации DAG в интерфейсе Airflow.
    tags=["steam", "api", "silo", "parquet"],
) as dag:

    # Получение профиля Steam

    # Создаём первую задачу Airflow для получения профиля.
    profile_task = PythonOperator(
        # Уникальное имя задачи внутри DAG.
        task_id="extract_profile",
        # Указываем Python-функцию, которую нужно выполнить.
        python_callable=extract_profile,
    )

    # Получение библиотеки игр Steam

    # Создаём вторую задачу Airflow для получения библиотеки игр.
    games_task = PythonOperator(
        # Уникальное имя задачи внутри DAG.
        task_id="extract_games",
        # Указываем Python-функцию, которую нужно выполнить.
        python_callable=extract_games,
    )

    # Независимое выполнение двух загрузок

    # Между задачами нет зависимости.
    # Airflow может выполнять получение профиля и игр параллельно,
    # если есть свободные ресурсы.
    [profile_task, games_task]

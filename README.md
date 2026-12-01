# jobwatch

Поиск вакансий для своих: сбор с досок и Telegram-каналов → жёсткий фильтр по профилям →
LLM-скринер → Telegram и Anytype. Python 3.9+, сторонние пакеты — только `telethon` и `certifi`.

## Как устроено

Всё состояние — один файл `state/jobwatch.db` (SQLite, `jobwatch_db.py`).

```
boards.py  (9 досок, опрос раз в 30 мин) ─┐
                                           ├─► state/jobwatch.db ─► acp_worker.py ─► jobwatch_mcp.py ─► Telegram / Anytype
monitor.py (Telegram-каналы, live)       ─┘         ▲                  (сессии агента)      (инструменты агента)
                                                     │
            profiles.json, keywords_*.txt, employer_blacklist.txt (синкаются каждый цикл)
```

1. **Сбор.** Каждый источник — маленький адаптер, падение одного не мешает остальным.
   Запись нормализована: `source, title, company, link, date, location, salary, text`.
2. **Жёсткий фильтр** по профилям (`profiles.json` + файлы ключевых слов). Мэтч =
   нет негативного шаблона И (сильное слово ИЛИ (нишевое И техническое)). Для досок
   нишевое+техническое ищется только в заголовке (крипто-доски упоминают wallet в каждом посте).
3. **База.** Мэтчи попадают в `vacancies` со статусом `matched` и привязкой к профилям.
   Дедуп — по URL (`seen_urls`) и по хэшу текста (`seen_texts`, общий для досок и Telegram,
   поэтому одна и та же вакансия в двух местах сохранится один раз). Первый успешный опрос
   источника — **seed**: всё помечается увиденным, мэтчи сохраняются с `origin='initial'`
   (в архив, агент их по умолчанию не обрабатывает). Запись идёт до пометки «увидено»,
   поэтому сбой между ними ничего не теряет.
4. **Агент.** `acp_worker.py` берёт вакансии из очереди, на каждую открывает сессию
   `opencode acp` с единственным инструментарием — `jobwatch_*` из `jobwatch_mcp.py`
   (все встроенные инструменты агента запрещены в `agent_workspace/opencode.json`).
   Агент проверяет компанию по реестру, ставит вердикт `deliver`/`reject` и пишет
   сообщение под каждый подходящий профиль; chat_id и токены резолвит сервер, модель их не видит.
   Пауза провайдера (квота, 429) не списывает попытку.
5. **Доставка.** Строки в `deliveries`: `pending → sent`, при ошибке — `failed` и повтор
   с бэкоффом 30 с · 2^n, максимум час. Telegram Bot API — в чат профиля; Anytype —
   карточка с сырой вакансией и стабильным ключом идемпотентности.

## Установка

```bash
python3 -m venv venv && . venv/bin/activate && pip install -r requirements.txt      # Linux / macOS
```

```powershell
python -m venv venv; .\venv\Scripts\python.exe -m pip install -r requirements.txt    # Windows
```

## Настройка

Скопируйте `.env.example` в `.env` и заполните. `.env` исключён из Git: не публикуйте
его и не присылайте токен в чат.

| Переменная | Назначение |
|---|---|
| `TELEGRAM_BOT_TOKEN` | токен бота от BotFather — обязателен для доставки |
| `ANYTYPE_URL`, `ANYTYPE_SPACE_ID`, `ANYTYPE_TYPE`, `ANYTYPE_API_KEY` | необязательно; без них в Anytype ничего не уходит |

Переменные окружения процесса имеют приоритет над `.env`. Ключ Anytype задаётся только
через `ANYTYPE_API_KEY` (шифрованные DPAPI-файлы больше не поддерживаются).

**Профили** — `profiles.json`: у каждого свои `keywords_strong/niche/tech.txt` и
`negative.txt` (можно общий), опционально `telegram` (username). Один Python-регекс на
строку, регистронезависимо; шаблон, начинающийся с буквы/цифры, получает левую границу
слова (`rust` не сработает на `trust`), правая открыта (`кошел` матчит `кошелёк`).
`employer_blacklist.txt` — работодатели, которых не отправлять никому; имена
нормализуются (организационно-правовые формы вроде LLC/ООО/GmbH отбрасываются,
«Алабуга» = «Alabuga»).

**Куда отправлять** — `profiles.chat_id` в базе, см. `set-chat` ниже.

## Запуск

```bash
python3 jobwatch_cli.py sync                          # профили + ключевые слова + ЧС -> база
python3 boards.py --once --only wwr --dry-run         # пробный опрос одного источника, ничего не пишет
python3 boards.py --loop --log-file logs/boards.log   # опросник; либо run_boards.sh start|stop|status|logs
python3 acp_worker.py --dry-run --limit 2             # дымовой тест агента (доставка имитируется)
python3 acp_worker.py --poll 60                       # рабочий режим воркера
```

Каталог `logs` создайте заранее. Путь к базе можно переопределить: `--db` у `boards.py`,
`acp_worker.py`, `jobwatch_cli.py` (и `JOBWATCH_DB` для `jobwatch_mcp.py`).

`monitor.py` — постоянный сборщик сообщений из Telegram-каналов папки «работа»
(резерв — `channels.txt`). Нужна авторизованная Telethon-сессия `session/jobwatch.session`
и `telegram.env` с `TG_API_ID`, `TG_API_HASH`, `TG_PHONE`; токен бота её не заменяет.
Управление: `run.sh start|stop|restart|status|reload|logs`. `ensure_running.sh` поднимает
VPN, монитор и опросник разом. `tg_transport.py` используется при `TG_TRANSPORT=http`.

hh.ru ходит только через локальный прокси (127.0.0.1:10808/10809). Без него источник
отключается: `JOBWATCH_HH=0`; остальные продолжат работать. Часть сайтов может отказывать
в доступе. Для HTTPS используется набор корневых сертификатов `certifi`.

## Оператору: `jobwatch_cli.py`

| Команда | Что делает |
|---|---|
| `status` | вакансии по статусам, доставки, источники, профили |
| `sync` | зеркалировать `profiles.json`, ключевые слова и ЧС в базу прямо сейчас |
| `telegram-chats` | чаты, которые бот видел, и их id (человек должен сначала написать боту `/start`) |
| `set-chat PROFILE_ID CHAT_ID` | привязать чат к профилю — туда пойдут сообщения агента |
| `drain` | выполнить отложенные доставки сейчас; реально отправляет, если не задан `JOBWATCH_DRY_RUN=1` |

**Добавить человека:** папка `profiles/<id>/` с его `keywords_*.txt` → запись в
`profiles.json` → он пишет боту `/start` → `telegram-chats` → `set-chat <id> <chat_id>`
→ `sync` (или просто дождаться следующего цикла опросника).

## Состояние и проверки

Не удаляйте `state/`: там база просмотренных вакансий, очередь доставки и реестр компаний.
Попытки и успехи хранятся отдельно для каждого получателя. У Telegram Bot API нет ключа
идемпотентности: при потере ответа после успешной отправки возможна повторная отправка.
Не запускайте два воркера агента (`acp_worker.py`) на одну базу — они будут отбирать
вакансии друг у друга.

```bash
python3 -B -m unittest discover -p 'test_*.py' -v
```

## Основные файлы

| Файл | Назначение |
|---|---|
| `boards.py` | Опрос досок вакансий |
| `hh_ru.py` | Адаптер hh.ru |
| `monitor.py` | Монитор Telegram-каналов |
| `jobwatch_common.py` | Фильтры, профили, Telegram-клиент, фильтр сообщений |
| `jobwatch_db.py` | Единственное хранилище: состояние сборщиков, вакансии, доставки, реестр компаний |
| `jobwatch_mcp.py` | MCP-сервер: инструменты агента (`get_vacancy`, `check_company`, `set_verdict`, `deliver`…) |
| `acp_client.py`, `acp_worker.py` | ACP-клиент `opencode acp` и оркестратор сессий агента |
| `jobwatch_cli.py` | Команды оператора |
| `profiles.json`, `keywords_*.txt`, `negative.txt`, `employer_blacklist.txt` | Настройки отбора |
| `agent_workspace/AGENTS.md` | Инструкция скринера для агента |
| `acp_poc*.py` | Исторический smoke-тест ACP, не часть конвейера |
| `test_*.py` | Тесты (unittest, без сети) |

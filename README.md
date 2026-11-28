# jobwatch

Сбор вакансий с сайтов и доставка в Anytype и Telegram.
Требуется Python 3.10+.

## Установка в Windows

```powershell
cd D:\scripts\jobwatch
& "$env:USERPROFILE\AppData\Local\Programs\Python\Python311\python.exe" -m venv venv
.\venv\Scripts\python.exe -m pip install -r requirements.txt
```

## Настройки

Токен Telegram-бота хранится в `.env` рядом с `deliver.py`:

```dotenv
TELEGRAM_BOT_TOKEN=токен_от_BotFather
```

Для новой установки скопируйте `.env.example` в `.env` и заполните токен.
На текущем компьютере токен уже перенесён. `.env` исключён из Git.
Не публикуйте этот файл и не присылайте токен в чат.

Все настройки доставки хранятся в `.env`: `TELEGRAM_BOT_TOKEN`,
`TELEGRAM_CHAT_ID`, `ANYTYPE_URL`, `ANYTYPE_SPACE_ID`, `ANYTYPE_TYPE`,
`ANYTYPE_API_KEY_FILE` (или `ANYTYPE_API_KEY`). Сейчас настроены пространство
«Вакансии» и чат `-5461426113`.
Другой env-файл можно указать через `deliver.py --env-file путь --follow`.
Переменные окружения процесса имеют приоритет над значениями из `.env`.

Для отправки в группу добавьте туда бота. Anytype должен быть запущен, а ключ API
должен иметь доступ к пространству. Ключ Anytype продолжает читаться из существующего
зашифрованного хранилища, указанного в `ANYTYPE_API_KEY_FILE`; альтернативно задайте
`ANYTYPE_API_KEY` в окружении или `.env`.

## Запуск

Сбор с сайтов, в отдельном окне PowerShell:

```powershell
.\venv\Scripts\python.exe -u boards.py --loop --log-file logs/boards.log
```

Создайте каталог `logs`, если его ещё нет: `New-Item -ItemType Directory -Force logs`.
Первый успешный опрос каждого источника сохраняет начальную выборку в
`boards_initial.jsonl`. Новые подходящие вакансии следующих опросов записываются
в `matches.jsonl`. Интервал опроса по умолчанию — 30 минут.

Доставка новых вакансий:

```powershell
.\run-delivery.ps1 Start
.\run-delivery.ps1 Status
.\run-delivery.ps1 Stop
```

После изменения `.env` остановите и снова запустите доставку.
Логи доставки: `state/delivery.log` и `state/delivery.err`.
Запуск доставки в текущем окне: `.\venv\Scripts\python.exe -u deliver.py --follow`.
Проверка API: `.\venv\Scripts\python.exe deliver.py --check` при остановленном обработчике.
Автозапуск при входе в Windows не настроен.

Для отправки всей начальной выборки остановите основной обработчик и выполните:

```powershell
.\venv\Scripts\python.exe deliver.py --once --input boards_initial.jsonl
```

Эта команда отправляет все ещё не доставленные вакансии из начальной выборки.
Перед запуском проверьте её объём.

## Основные файлы

| Файл | Назначение |
|---|---|
| `boards.py` | Опрос сайтов вакансий |
| `hh_ru.py` | Адаптер hh.ru |
| `jobwatch_common.py` | Фильтры, профили, состояние и Telegram-клиент |
| `deliver.py` | Отдельная очередь доставки в Anytype и Telegram Bot API |
| `run-delivery.ps1` | Запуск, остановка и диагностика доставки в Windows |
| `profiles.json`, `keywords_*.txt`, `negative.txt` | Настройки отбора |
| `employer_blacklist.txt` | Исключаемые работодатели для hh.ru |
| `test_boards.py`, `test_deliver.py` | Регрессионные тесты |

`monitor.py` — дополнительный постоянный сборщик сообщений Telegram.
Он требует отдельной авторизованной Telethon-сессии `session/jobwatch.session`
и файла `telegram.env` с `TG_API_ID`, `TG_API_HASH`, `TG_PHONE`.
Утилиты входа и разовых действий удалены; токен бота не заменяет Telethon-сессию.
`tg_transport.py` используется при `TG_TRANSPORT=http`.
`channels.txt` служит резервным списком источников, если папки «работа» нет.
Скрипты `.sh` предназначены для запуска и контроля процессов в Linux.

hh.ru использует локальный прокси на портах 10808/10809.
Без него источник можно отключить: `$env:JOBWATCH_HH='0'` перед запуском парсера.
Другие источники продолжат работать. Часть сайтов может отказывать в доступе.
Для HTTPS-источников используется набор корневых сертификатов `certifi`.

Существующая необязательная отправка webhook настраивается через `webhook.env`.
Для прямой доставки в Anytype и Telegram webhook не требуется.

## Состояние и проверки

Не удаляйте `state/`: там база просмотренных вакансий и очередь доставки.
Успехи и повторные попытки сохраняются отдельно для каждого получателя.
Неудачные попытки повторяются с задержкой от 30 секунд до часа.
Anytype получает стабильный ключ идемпотентности; созданная карточка читается обратно.
У Telegram Bot API нет такой защиты: при потере ответа после успешной отправки
или аварийном завершении до записи результата возможна повторная отправка.
Не запускайте несколько обработчиков с разными базами очереди на один чат.

```powershell
.\venv\Scripts\python.exe -B -m unittest discover -p 'test_*.py' -v
```

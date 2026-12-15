# Reverse L4 Proxy Gateway & Android Agent SDK

[English version](README.md)

Минимальный прототип обратного L4-прокси: клиент отправляет `HTTP CONNECT` на шлюз (`cmd/gateway`), шлюз открывает мультиплексированный стрим к агенту (`pkg/agentsdk`), а агент устанавливает TCP-соединение до целевого `host:port` и двунаправленно проксирует сырой TCP-поток.

## Запуск и проверка

Локально (Go 1.27+):
```bash
# Терминал 1 — шлюз
go run ./cmd/gateway -proxy-addr :8080 -agent-addr :9000 -token dev-secret

# Терминал 2 — CLI-обёртка над SDK агента
go run ./cmd/agent -endpoint 127.0.0.1:9000 -token dev-secret

# Терминал 3 — проверка через curl
curl -v -x http://localhost:8080 https://example.com
```

Или через Docker Compose: `docker compose up --build` и `curl -v -x http://localhost:8080 https://example.com`.  
Тесты с детектором гонок: `go test -race ./...`. Сборка Android `.aar`: `make android` (`gomobile bind -target=android ... ./pkg/agentsdk`).

## Архитектурные решения

- **Мультиплексор — `hashicorp/yamux`:** реализует `net.Conn`, даёт window-based backpressure и keepalive без лишней сложности. Повторное подключение валидного агента заменяет старую сессию (закрывая предыдущую), чтобы не блокироваться на «полуоткрытых» TCP-сессиях.
- **Протокол (`internal/protocol`):** строковый фрейминг до `\n` с лимитом длины (1 КБ) и небуферизующим чтением: `AUTH <token>\n` → `OK\n`/`ERR UNAUTHORIZED\n` до старта yamux; `<host:port>\n` → `OK\n`/`ERR BUSY\n`/`ERR DIAL\n` на каждый стрим.
- **Поведение `Agent.Start(token, endpoint string) error`:** **блокирующее** — синхронно возвращает ошибки подключения/аутентификации и держит цикл `AcceptStream()` до `Stop()` (при штатной остановке возвращает `nil`). В Kotlin вызывается на `Dispatchers.IO`, а `Stop()` потокобезопасно закрывает сессию и дожидается выхода всех горутин.
- **Не включено в прототип:** TLS/mTLS между агентом и шлюзом (в проде — `tls.Dial` с certificate pinning) и автореконнект (в проде — цикл с exponential backoff + jitter и привязка к `ConnectivityManager`).

## Топ-4 проблемы в продакшене на Android

1. **Фоновые ограничения ОС, батарея и жизненный цикл сервиса**
   - **Описание:** Android ограничивает сеть в Doze Mode, OEM-прошивки убивают фоновые процессы, тип `dataSync` в Android 15 ограничен 6 часами, а частый keepalive (`15s`) и блокирующий `Stop()` на Main-потоке бьют по батарее и Android Vitals (ANR / `onTimeout()`).
   - **Как решал бы:** `Foreground Service` с подходящим типом (`specialUse`) и видимым уведомлением (пользователь дал approve); вызов `Start()`/`Stop()` строго на `Dispatchers.IO` с жёстким drain-таймаутом (<= 2 с); адаптивный keepalive (45–90 с) и лимиты памяти/стримов под слабые устройства.

2. **Нестабильные мобильные сети и обрывы связи**
   - **Описание:** при смене сети (Wi-Fi/LTE/5G) или таймауте CGNAT старый TCP-сокет зависает без `RST`, нестандартные порты режутся файрволами, а потеря пакета в TCP тормозит все стримы (Head-of-Line blocking).
   - **Как решал бы:** вынести шлюз на порт `443` и перейти на **QUIC** (Connection Migration при смене IP, без TCP HoL) с fallback на TLS/TCP/443; добавить автореконнект (exponential backoff + jitter) и немедленный реконнект по событиям `ConnectivityManager.NetworkCallback`.

3. **Безопасность, SSRF**
   - **Описание:** без шифрования трафик и токен уязвимы, статический токен легко извлечь из APK, без фильтра IP агент открывает доступ в домашнюю LAN (`127.0.0.1`, `192.168.0.0/16`).
   - **Как решал бы:** обязательный TLS 1.3 / mTLS + certificate pinning; двухуровневая авторизация (`partner_id` + Bootstrap API + Play Integrity → короткоживущий JWT); фильтр приватных/loopback IP в `net.Dialer.Control` (против SSRF и DNS rebinding).

4. **Несколько приложений с SDK на одном устройстве**
   - **Описание:** несколько партнёрских приложений с SDK на одном телефоне конкурируют за батарею и сокеты, при этом нельзя блокировать дубликаты только по IP — за CGNAT на одном IP сидят сотни разных устройств.
   - **Как решал бы:** серверная координация — дубликатам на одном устройстве шлюз отдаёт `STANDBY <TTL>` (чтобы приложение «уснуло» без лишних реконнектов), а на общий публичный IP накладывает суммарный лимит стримов и полосы.

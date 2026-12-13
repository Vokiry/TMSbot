# Twitch Music Stack (Rust + Slint)

Лёгкое нативное десктоп-приложение для стримеров: **автоматически и плавно ставит вашу фоновую музыку на паузу во время заказанных треков и возобновляет её с той же секунды после окончания заказа**.

> Предыдущая версия на Python и OBS-скриптах сохранена в ветке `legacy-python`.

---

## Что уже реализовано (v0.2 — База Этапа 1)

- **Нативный интерфейс на Slint (`ui/app.slint`):** минимальное потребление RAM/CPU (~10–15 МБ), без Electron и WebView2 (работает даже на урезанных игровых сборках Windows LTSC / ReviOS / AtlasOS).
- **Таргетированное управление фоновым плеером (`src/media/`):**
  - **Windows:** WinRT SMTC (`GetSessions()` с выбором конкретного плеера и жёстким чёрным списком для `obs-browser-page.exe` / `obs64.exe` / `mpv`) + плавный **WASAPI fade-out / fade-in** громкости.
  - **Linux:** нативный MPRIS2 через D-Bus (`zbus`).
  - **Kopuz:** нативная поддержка через `kopuzctl`.
  - Кнопка **«Тест паузы»** прямо в окне настроек.
- **Строгая машина состояний (`src/state.rs`):**
  - Гистерезис (порог включения, порог тишины и выдержка тишины в секундах).
  - Учёт ручной паузы (`paused_by_us`): если вы сами поставили музыку на паузу до заказа, приложение не включит её обратно.
  - Fail-open восстановление: при аварийном закрытии флаг паузы снимается при следующем запуске.
- **Прямое подключение к OBS WebSocket v5 (`src/triggers/obs_ws.rs`):**
  - Не требует установки сторонних плагинов (вроде Advanced Scene Switcher) и `.bat`/PowerShell-скриптов.
  - Работает с любыми виджетами заказов в OBS (**DonatePay, Donatty, Trula, DonationAlerts, MemeAlerts, StreamElements**).
- **Подготовка RU-устойчивого транспорта для YouTube (`src/network/`):**
  - Авто-поиск локальных прокси-портов (Hiddify, v2rayN, Nekoray, Clash, ByeDPI) и Split-Routing только для заблокированных доменов (`youtube.com`, `youtu.be`, `soundcloud.com`).

## Дорожная карта (Этап 2)

- Встроенный **Userspace TLS-Split прокси** (без прав администратора и без WinDivert — безопасно для античитов).
- Авторизация **Twitch Public Client (Device Code Flow)** в 2 клика без Developer Console.
- Встроенный приём заказов за баллы канала и чат-команды (`!sr`, `!skip`) с поддержкой **YouTube / VK Video / Rutube / SoundCloud** и автозагрузкой `mpv` + `yt-dlp` + `deno`.
- Системный трей + локальный мини-сервер для **OBS Custom Dock** и **Now Playing Overlay**.

## Сборка из исходников

```bash
cargo test
cargo run
```

Сборка готовых бинарников под Windows x64 (`.exe`) и Linux x64 настроена в `.github/workflows/ci.yml`.

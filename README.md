---
title: Binance Futures Crypto Screener
emoji: 🚨
colorFrom: red
colorTo: gray
sdk: docker
app_port: 7860
pinned: false
---

# Binance Futures Crypto Screener

Telegram-бот для Binance Futures USDT-M.

## Логика

1. Монеты с объемом за 24 часа от $10,000,000.
2. LIVE-движение 1-минутной свечи от 5%.
3. LIVE-движение 5-минутной свечи от 10%.
4. Аномалия объема текущей 5-минутной свечи относительно среднего объема за последние 12 закрытых 5m свечей (x5+).

Сигналы приходят до закрытия свечи.
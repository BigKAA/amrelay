# amrelay

[![Go Version](https://img.shields.io/badge/go-1.25-00ADD8.svg)](https://golang.org/)
[![License](https://img.shields.io/badge/license-Apache%202.0-green.svg)](./LICENSE)

**Релей алертов между несколькими Prometheus Alertmanager и централизованным keep**

[English version (README.md)](./README.md)

## Назначение

**amrelay** - сервис на Go, который передаёт алерты между несколькими
Prometheus Alertmanager и централизованным keep (keephq). Сервис сам опрашивает
API Alertmanager (`GET /api/v2/alerts`) каждого подключения, доставляет события
алертов в keep, а в режиме `fork` управляет silence в Alertmanager через единый
контролируемый вход.

Сервис работает с двумя независимыми HTTP-слушателями. Основной API слушает
порт `:8080` (управление silence и фасад Alertmanager), телеметрический сервер -
`:8081` (метрики, пробы, статусные конечные точки, встроенный WEB UI).

## Статус

В разработке, релизов пока нет.

## Документация

ARCHITECTURE.md и инструкции по использованию появятся в версии 0.1.0.

## Лицензия

Apache License 2.0 - подробности в [LICENSE](./LICENSE).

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

## Координация реплик

Несколько реплик amrelay могут делить один набор Alertmanager. Каждую цель
опрашивает ровно одна из них. Поведение выбирается секцией `coordination` и
действует в обоих режимах релея:

- `coordination.type: none` (по умолчанию) - реплика работает одна и владеет
  всеми целями;
- `coordination.type: static` - цели делятся между фиксированным числом
  реплик по шардам. Реплика владеет целью, когда
  `uint64(sha256(name)[0:8], big-endian) % shard_count == shard_index`.
  Правило не требует обмена данными. Каждая реплика вычисляет то же
  разбиение из одних лишь имён целей. Задаются `shard_index` (с нуля) и
  `shard_count`.

Реплика, не владеющая целью, не опрашивает её. В статусе такой цели
`owned: false` и состояние `unowned`. При этом она обслуживает весь silence
API и фасад Alertmanager - представление алертов и silence по fingerprint
такая реплика собирает свежим запросом к Alertmanager, поэтому любую заявку
может обслужить любая реплика, а опрашивает - ровно одна.

Метрика `amrelay_lease_active{target}` равна 1 на владеющей реплике и 0 на
остальных. Два правила алертинга покрывают развертывание из нескольких
реплик:

- `amrelay_lease_active{target} == 1 and amrelay_up{target} == 0` - владелец
  видит цель недоступной;
- `sum by (target) (amrelay_lease_active) == 0` - цель не принадлежит никому.

Тип координации `k8s` (по Lease на цель, переход цели к выжившей реплике в
пределах `coordination.lease_duration`) пока не реализован.

## Статус

В разработке, релизов пока нет.

## Документация

ARCHITECTURE.md и инструкции по использованию появятся в версии 0.1.0.

## Лицензия

Apache License 2.0 - подробности в [LICENSE](./LICENSE).

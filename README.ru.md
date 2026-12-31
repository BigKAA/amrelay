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

Несколько реплик amrelay могут делить один набор Alertmanager. Пока все
реплики работают, каждую цель опрашивает ровно одна из них. Когда реплика
недоступна, её цели не опрашивает никто - именно это ловит второе правило
алертинга ниже. Поведение выбирается секцией `coordination` и действует в
обоих режимах релея:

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

Владеющая реплика отвечает представлением алертов из своего снимка, не
обращаясь к Alertmanager. Сразу после передачи цели этот снимок еще пуст:
до первого успешного опроса новой сессии представление алертов пусто, а
silence по fingerprint отвечает 404 `unknown fingerprint`, хотя реплика
без владения собрала бы свежие данные. Окно закрывается первым же опросом -
он начинается сразу после получения владения.

Метрика `amrelay_lease_active{target}` равна 1 на владеющей реплике и 0 на
остальных. Два правила алертинга покрывают развертывание из нескольких
реплик:

- `amrelay_lease_active{target} == 1 and amrelay_up{target} == 0` - владелец
  видит цель недоступной;
- `sum by (target) (amrelay_lease_active) == 0` - цель не принадлежит никому.

### Тип координации `k8s`

`coordination.type: k8s` выбирает одного владельца на цель через Kubernetes
Lease (`coordination.k8s.io/v1`). Реплики могут добавляться, уходить и
падать без фиксированного разбиения:

```yaml
coordination:
  type: k8s
  # lease_duration: 30s          # D: продление каждые D/3, потеря после 2D/3
  # namespace: amrelay            # по умолчанию: namespace сервис-аккаунта пода
  # identity: amrelay-0           # по умолчанию: имя хоста (имя пода)
```

- Одна Lease на цель, имя `amrelay-<sha256(target)[:16 hex]>`
  (`billing` -> `amrelay-0c95c7ece1ce1a97`, `network` ->
  `amrelay-3009be769fb8f956`, `payments` -> `amrelay-df384ae97c77ad30`).
  Имя детерминировано, поэтому в RBAC можно заранее перечислить имена через
  `resourceNames`. Lease несет метку `amrelay.target` с именем цели
  (`kubectl get leases -l amrelay.target=billing`). Это метка, а не
  аннотация: `LeaseLock` из client-go переносит из метаданных лока только
  метки, аннотации отбрасываются.
- Реплика владеет целью, пока продлевает Lease. При
  `coordination.lease_duration` = D (по умолчанию 30 с) продление идет
  каждые D/3 (10 с), цель теряется, если продления не удавались 2D/3 (20 с),
  а `coordination.identity` - идентичность владельца в Lease. Она обязана
  быть уникальной на реплику (имя пода по умолчанию уникально).
- После аккуратной остановки Lease освобождаются сразу, и цели сразу
  подхватывает другая реплика; после падения переход занимает до
  `lease_duration`. Реплика, потерявшая цель, перестает ее опрашивать и
  очищает состояние без `resolved`-событий - сверка нового владельца закроет
  то, что закрылось при передаче. Реплика без цели обслуживает весь silence
  API и фасад Alertmanager, как и в режиме `static`.
- Готовность (`/readyz`) в режиме `k8s` отвечает 200 только после ответа
  Kubernetes API; вне кластера режим отказывается стартовать с кодом 1.
- Остановка: сначала останавливается поллер (его работа и есть то, что
  охраняет владение), затем координатор освобождает Lease параллельно с
  сливом очередей диспетчера - освобождение может занять до renew-дедлайна,
  если API-сервер виснет, поэтому оно не съедает бюджет слива.
- Нагрузка на API-сервер: каждая реплика делает около `цели x 3` запроса за
  `lease_duration` (одна проба на старте, затем продления по целям с
  редкими повторами после конфликтов).

Lease нужны права в namespace этих Lease. `create` нельзя ограничить через
`resourceNames` (имя на момент проверки прав еще не существует), поэтому
оно вынесено в отдельное правило; `get` и `update` ограничены
детерминированными именами:

```yaml
apiVersion: v1
kind: ServiceAccount
metadata:
  name: amrelay
  namespace: amrelay
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: amrelay-leases
  namespace: amrelay
rules:
  - apiGroups: ["coordination.k8s.io"]
    resources: ["leases"]
    verbs: ["create"]
  - apiGroups: ["coordination.k8s.io"]
    resources: ["leases"]
    resourceNames:
      - amrelay-0c95c7ece1ce1a97   # billing
      - amrelay-3009be769fb8f956   # network
      - amrelay-df384ae97c77ad30   # payments
    verbs: ["get", "update"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: amrelay-leases
  namespace: amrelay
subjects:
  - kind: ServiceAccount
    name: amrelay
    namespace: amrelay
roleRef:
  kind: Role
  name: amrelay-leases
  apiGroup: rbac.authorization.k8s.io
```

Два правила алертинга выше действуют и для `k8s` без изменений.

## Статус

В разработке, релизов пока нет.

## Документация

ARCHITECTURE.md и инструкции по использованию появятся в версии 0.1.0.

## Лицензия

Apache License 2.0 - подробности в [LICENSE](./LICENSE).

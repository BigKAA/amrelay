# amrelay

[![Go Version](https://img.shields.io/badge/go-1.25-00ADD8.svg)](https://golang.org/)
[![License](https://img.shields.io/badge/license-Apache%202.0-green.svg)](./LICENSE)

**Alert relay between Prometheus Alertmanager instances and a centralized Keep**

[Русская версия (README.ru.md)](./README.ru.md)

## Overview

**amrelay** is a Go service that relays alerts between several Prometheus Alertmanager instances and a centralized Keep (keephq). It polls the Alertmanager API (`GET /api/v2/alerts`) of every configured Alertmanager, delivers alert events to Keep, and in `fork` mode also manages Alertmanager silences through a single controlled entry point.

The service runs two independent HTTP listeners: the main API on `:8080` (silence management and the Alertmanager facade) and a telemetry server on `:8081` (metrics, probes, status endpoints, and a built-in WEB UI).

## Status

In development, no release yet.

## Documentation

ARCHITECTURE.md and usage documentation will appear in version 0.1.0.

## License

Apache License 2.0 - see [LICENSE](./LICENSE) for details.

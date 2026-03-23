# Changelog

## [Unreleased]

## [0.1.1] - 2026-03-23

- Initial release
- Hue Bridge V2 CLIP API support
- SSE (Server-Sent Events) for real-time state updates
- Bridge auto-discovery via mDNS and meethue.com
- Link-button pairing flow with automatic retry
- Supported resource types:
  - **light** — on, brightness, colorTemperature (mirek), colorX/colorY (CIE xy)
  - **motion** — motion detection (boolean)
  - **temperature** — temperature sensor (°C)
  - **light_level** — illuminance sensor (lux)
  - **button** — push/repeat/shortRelease/longRelease/longPress events
  - **contact** — contact sensor (boolean)
  - **device_power** — battery level (%)
- Device-centric object model (one Homfy object per Hue device)
- Periodic full sync as safety net alongside SSE
- Plugin configuration via `hue.config.*` properties

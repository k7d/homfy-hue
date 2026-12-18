# Changelog

## [Unreleased]

### Added

- Rename devices on the bridge from Homfy, and show names changed in the Hue app right away instead of after a restart. Requires a Homfy release with display-name support.

### Changed

- New devices are keyed by their bridge device ID instead of their name, so renaming a device in the Hue app keeps its Homfy object, name and history. Existing devices keep their current IDs.

### Fixed

- Object names set with `homfy object rename` or in the desktop app are no longer lost when the plugin restarts.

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

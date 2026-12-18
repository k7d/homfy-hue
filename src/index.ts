// Philips Hue plugin for Homfy
// Supports Hue Bridge V2 (CLIP API v2) with SSE for real-time updates.
//
// Configs are stored in ~/.homfy/config/hue/<object-id>.json
// Bridge discovery via mDNS (_hue._tcp) and meethue.com cloud discovery.
// Pairing requires pressing the link button on the bridge.
//
// Resource types mapped to Homfy objects:
//   light  — on, brightness, colorTemperature (Kelvin), color (hex e.g. "ff8800")
//   motion — motion (boolean)
//   temperature — temperature (float, °C)
//   lightLevel — lightLevel (integer, lux)
//   button — push/longPress/shortRelease/longRelease/repeat events
//   contactSensor — contact (boolean)
//   devicePower — batteryLevel (integer, %)
//
// Each Hue device becomes a Homfy object, with services merged into one.
// Objects are keyed by the bridge's device UUID, so renaming a device keeps its object.
// Homfy names them by camelCasing the bridge's device name; rename them with `homfy object rename`.
//
// Plugin config is exposed as properties on an object named "hue":
//   homfy get hue.config                      — view all config
//   homfy set hue.config.pollingInterval 30000 — update polling interval
//   homfy set hue.config.bridgeHost 192.168.1.10 — manually set bridge IP

import { statSync } from "node:fs";
import { join } from "node:path";
import { Bonjour } from "bonjour-service";
import type { CieXy, ObjectHandle, PluginAPI } from "homfy";
import { hexToXy, rgbToHex, xyToRgb } from "homfy";

// ── Types ───────────────────────────────────────────────────

interface HueBridgeConfig {
  host: string;
  appKey: string;
  bridgeId?: string;
}

interface HueDeviceConfig {
  id: string; // Hue device UUID
  displayName: string;
  modelId?: string;
  manufacturer?: string;
  productName?: string;
  services: HueServiceRef[];
}

interface HueServiceRef {
  rid: string;
  rtype: string;
}

interface HueResource {
  id: string;
  id_v1?: string;
  type: string;
  owner?: { rid: string; rtype: string };
  metadata?: { name?: string; archetype?: string; control_id?: number };
  on?: { on: boolean };
  dimming?: { brightness: number; min_dim_level?: number };
  color_temperature?: {
    mirek: number | null;
    mirek_valid?: boolean;
    mirek_schema?: { mirek_minimum: number; mirek_maximum: number };
  };
  color?: {
    xy: { x: number; y: number };
    gamut_type?: string;
  };
  motion?: {
    motion: boolean;
    motion_valid?: boolean;
    motion_report?: { changed: string; motion: boolean };
  };
  temperature?: {
    temperature: number;
    temperature_valid?: boolean;
    temperature_report?: { changed: string; temperature: number };
  };
  light?: {
    light_level: number;
    light_level_valid?: boolean;
    light_level_report?: { changed: string; light_level: number };
  };
  button?: {
    button_report?: { event: string; updated: string };
    last_event?: string;
  };
  contact_report?: {
    state: string; // "contact" | "no_contact"
    changed?: string;
  };
  enabled?: boolean;
  power_state?: {
    battery_state?: string;
    battery_level?: number;
  };
  product_data?: {
    model_id?: string;
    manufacturer_name?: string;
    product_name?: string;
    software_version?: string;
    certified?: boolean;
  };
  services?: { rid: string; rtype: string }[];
  children?: { rid: string; rtype: string }[];
  status?: string;
}

interface ClipV2Response {
  errors: Array<{ description: string }>;
  data: HueResource[];
}

interface SseEvent {
  id?: string;
  type?: string;
  data: HueResource[];
  creationtime?: string;
}

// ── Rate-limited request queue ──────────────────────────────
//
// The Hue Bridge CLIP API v2 rate-limits requests and returns HTTP 429
// when overwhelmed.  All bridge requests go through this queue so they
// are serialised with a minimum gap, and 429s are retried with backoff.

const createRequestQueue = (minIntervalMs: number = 100, maxRetries: number = 3) => {
  let lastRequestTime = 0;
  let pending: Promise<void> = Promise.resolve();

  const enqueue = <T>(fn: () => Promise<T>): Promise<T> => {
    const task: Promise<T> = pending.then(async () => {
      const now = Date.now();
      const wait = Math.max(0, minIntervalMs - (now - lastRequestTime));
      if (wait > 0) await new Promise((r) => setTimeout(r, wait));

      for (let attempt = 0; attempt <= maxRetries; attempt++) {
        try {
          lastRequestTime = Date.now();
          return await fn();
        } catch (err) {
          const is429 = err instanceof Error && err.message.includes("HTTP 429");
          if (is429 && attempt < maxRetries) {
            const backoff = 1000 * 2 ** attempt; // 1 s, 2 s, 4 s
            await new Promise((r) => setTimeout(r, backoff));
            continue;
          }
          throw err;
        }
      }
      throw new Error("Request failed after retries");
    });

    // Next task waits for this one (swallow errors so the queue keeps moving)
    pending = task.then(
      () => {},
      () => {},
    );
    return task;
  };

  return { enqueue };
};

const bridgeQueue = createRequestQueue(100, 3);

// ── HTTPS CLIP API client ───────────────────────────────────

// Hue bridge uses a self-signed certificate — skip TLS verification for bridge
// requests only via a custom undici dispatcher (avoids the global env-var warning).
import { Agent } from "undici";

const insecureDispatcher = new Agent({ connect: { rejectUnauthorized: false } });

const clipGet = (host: string, appKey: string, resource: string): Promise<ClipV2Response> =>
  bridgeQueue.enqueue(async () => {
    const res = await fetch(`https://${host}/clip/v2/resource/${resource}`, {
      method: "GET",
      headers: { "hue-application-key": appKey },
      signal: AbortSignal.timeout(10000),
      // @ts-expect-error -- Node 22+ supports `dispatcher` on global fetch
      dispatcher: insecureDispatcher,
    });
    if (!res.ok) throw new Error(`CLIP GET ${resource}: HTTP ${res.status}`);
    return (await res.json()) as ClipV2Response;
  });

const clipPut = (
  host: string,
  appKey: string,
  resource: string,
  id: string,
  body: Record<string, unknown>,
): Promise<void> =>
  bridgeQueue.enqueue(async () => {
    const res = await fetch(`https://${host}/clip/v2/resource/${resource}/${id}`, {
      method: "PUT",
      headers: {
        "hue-application-key": appKey,
        "Content-Type": "application/json",
      },
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(5000),
      // @ts-expect-error -- Node 22+ supports `dispatcher` on global fetch
      dispatcher: insecureDispatcher,
    });
    if (!res.ok) {
      const text = await res.text().catch(() => "");
      let detail = text;
      try {
        detail = (JSON.parse(text) as ClipV2Response).errors?.map((e) => e.description).join(", ") || text;
      } catch {
        // Not JSON; keep the raw text
      }
      throw new Error(`CLIP PUT ${resource}/${id}: HTTP ${res.status} ${detail}`);
    }
  });

// ── Bridge registration (link button) ───────────────────────

const registerApp = async (host: string, appName: string = "homfy#hue"): Promise<string> => {
  const res = await fetch(`http://${host}/api`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ devicetype: appName, generateclientkey: true }),
    signal: AbortSignal.timeout(5000),
  });
  const data = (await res.json()) as Array<{
    success?: { username: string };
    error?: { description: string };
  }>;
  if (data[0]?.error) throw new Error(data[0].error.description);
  if (!data[0]?.success?.username) throw new Error("Unexpected registration response");
  return data[0].success.username;
};

// ── SSE event stream ────────────────────────────────────────

interface SseConnection {
  close(): void;
}

const connectSse = (
  host: string,
  appKey: string,
  onEvent: (events: SseEvent[]) => void,
  onError: (err: Error) => void,
  onClose: () => void,
): SseConnection => {
  let alive = true;
  let controller: AbortController | null = new AbortController();

  const run = async () => {
    try {
      const res = await fetch(`https://${host}/eventstream/clip/v2`, {
        method: "GET",
        headers: {
          "hue-application-key": appKey,
          Accept: "text/event-stream",
        },
        signal: controller!.signal,
        // @ts-expect-error -- Node 22+ supports `dispatcher` on global fetch
        dispatcher: insecureDispatcher,
      });

      if (!res.ok || !res.body) {
        throw new Error(`SSE connect failed: HTTP ${res.status}`);
      }

      const reader = res.body as AsyncIterable<Uint8Array>;
      const decoder = new TextDecoder();
      let buffer = "";

      for await (const chunk of reader) {
        if (!alive) break;
        buffer += decoder.decode(chunk, { stream: true });

        // SSE messages are separated by double newlines
        const parts = buffer.split("\n\n");
        buffer = parts.pop()!;

        for (const part of parts) {
          if (!part.trim()) continue;

          // Parse SSE fields
          let dataStr = "";
          for (const line of part.split("\n")) {
            if (line.startsWith("data: ")) {
              dataStr += line.slice(6);
            }
          }

          if (dataStr) {
            try {
              const events = JSON.parse(dataStr) as SseEvent[];
              onEvent(events);
            } catch {
              // skip unparseable events
            }
          }
        }
      }
    } catch (err) {
      if (alive) onError(err as Error);
    } finally {
      if (alive) onClose();
    }
  };

  run();

  return {
    close() {
      alive = false;
      controller?.abort();
      controller = null;
    },
  };
};

// ── Mirek ↔ Kelvin conversion ───────────────────────────────

const mirekToKelvin = (mirek: number): number => Math.round(1_000_000 / mirek);
const kelvinToMirek = (kelvin: number): number => Math.round(1_000_000 / kelvin);

// ── Hue light level → lux conversion ───────────────────────

const hueToLux = (hueLevel: number): number => {
  // Hue reports light level as 10000 * log10(lux) + 1
  return Math.round(10 ** ((hueLevel - 1) / 10000));
};

// ── Button event name mapping ───────────────────────────────

const BUTTON_EVENT_MAP: Record<string, string> = {
  initial_press: "push",
  repeat: "repeat",
  short_release: "shortRelease",
  long_release: "longRelease",
  long_press: "longPress",
};

const BUTTON_EVENT_NAMES = ["push", "repeat", "shortRelease", "longRelease", "longPress"] as const;

// ── State applicators ───────────────────────────────────────

/** Update color property from CIE xy + brightness */
const setColorFromXy = (obj: ObjectHandle, xy: CieXy) => {
  const rgb = xyToRgb(xy);
  obj.set("color", rgbToHex(rgb));
};

const applyLightState = (obj: ObjectHandle, resource: HueResource) => {
  if (resource.on) obj.set("on", resource.on.on);
  if (resource.dimming) obj.set("brightness", Math.round(resource.dimming.brightness));
  if (resource.color_temperature?.mirek != null) {
    obj.set("colorTemperature", mirekToKelvin(resource.color_temperature.mirek));
  }
  if (resource.color?.xy && resource.dimming) {
    setColorFromXy(obj, {
      x: resource.color.xy.x,
      y: resource.color.xy.y,
      brightness: resource.dimming.brightness,
    });
  }
};

const applyMotionState = (obj: ObjectHandle, resource: HueResource) => {
  if (resource.motion) {
    const val = resource.motion.motion_report?.motion ?? resource.motion.motion;
    obj.set("motion", val);
  }
};

const applyTemperatureState = (obj: ObjectHandle, resource: HueResource) => {
  if (resource.temperature) {
    const val = resource.temperature.temperature_report?.temperature ?? resource.temperature.temperature;
    obj.set("temperature", Math.round(val * 10) / 10);
  }
};

const applyLightLevelState = (obj: ObjectHandle, resource: HueResource) => {
  if (resource.light) {
    const val = resource.light.light_level_report?.light_level ?? resource.light.light_level;
    obj.set("lightLevel", hueToLux(val));
  }
};

const applyContactState = (obj: ObjectHandle, resource: HueResource) => {
  if (resource.contact_report) {
    obj.set("contact", resource.contact_report.state === "contact");
  }
};

const applyDevicePowerState = (obj: ObjectHandle, resource: HueResource) => {
  if (resource.power_state?.battery_level != null) {
    obj.set("batteryLevel", resource.power_state.battery_level);
  }
};

// ── Plugin ──────────────────────────────────────────────────

export default function (plugin: PluginAPI) {
  // ── Config object ───────────────────────────────────────

  const savedConfig = plugin.config.load<Record<string, unknown>>(plugin.pluginId);
  let pollingInterval = typeof savedConfig?.pollingInterval === "number" ? savedConfig.pollingInterval : 60000;
  let bridgeHost = typeof savedConfig?.bridgeHost === "string" ? savedConfig.bridgeHost : "";

  const configObject = plugin.registerObject(plugin.pluginId, { name: plugin.pluginId });
  configObject.defineProperty("config.pollingInterval", {
    type: "integer",
    writable: true,
    value: pollingInterval,
  });
  configObject.defineProperty("config.bridgeHost", {
    type: "string",
    writable: true,
    value: bridgeHost,
  });
  configObject.defineProperty("config.paired", {
    type: "boolean",
    writable: false,
    value: false,
  });

  const savePluginConfig = () => {
    const existing = plugin.config.load<Record<string, unknown>>(plugin.pluginId) ?? {};
    plugin.config.save(plugin.pluginId, { ...existing, pollingInterval, bridgeHost });
  };

  // ── Bridge state ────────────────────────────────────────

  let bridgeConfig: HueBridgeConfig | null = null;
  const savedBridge = plugin.config.load<HueBridgeConfig>("_bridge");
  if (savedBridge?.host && savedBridge?.appKey) {
    bridgeConfig = savedBridge;
    configObject.set("config.paired", true);
    if (!bridgeHost) bridgeHost = savedBridge.host;
  }

  // Map from device UUID → its object and the name the bridge last reported
  const deviceObjects = new Map<string, { handle: ObjectHandle; objectId: string; name: string }>();
  // Map from Hue service UUID → { objectHandle, objectId, serviceType }
  const serviceMap = new Map<string, { handle: ObjectHandle; objectId: string; type: string; deviceId: string }>();
  // Map from device UUID → list of service UUIDs for button name prefixing
  const deviceButtons = new Map<string, Array<{ rid: string; controlId?: number }>>();

  let sseConnection: SseConnection | null = null;
  let pollTimer: ReturnType<typeof setInterval> | null = null;

  // ── Object setup ────────────────────────────────────────

  // Object IDs by device UUID, from saved configs. Older versions derived object IDs from device names;
  // a device renamed on the bridge then left a stale config behind, so the newest config wins.
  const savedObjectIds = new Map<string, string>();
  plugin.config
    .list()
    .map((objectId) => ({ objectId, mtime: statSync(join(plugin.config.dir, `${objectId}.json`)).mtimeMs }))
    .toSorted((a, b) => a.mtime - b.mtime)
    .forEach(({ objectId }) => {
      const id = plugin.config.load<Partial<HueDeviceConfig>>(objectId)?.id;
      if (typeof id === "string") savedObjectIds.set(id, objectId);
    });

  /** Show and remember a device name from the bridge, for example after a rename in the Hue app. */
  const applyDeviceName = (deviceId: string, name: string) => {
    const device = deviceObjects.get(deviceId);
    if (!device || device.name === name) return;
    device.name = name;
    device.handle.setDisplayName(name);
    plugin.config.save(device.objectId, {
      ...plugin.config.load<Record<string, unknown>>(device.objectId),
      displayName: name,
    });
  };

  const setupDevice = (device: HueResource, allResources: Map<string, HueResource>) => {
    const deviceName = device.metadata?.name ?? device.id;
    const objectId = savedObjectIds.get(device.id) ?? device.id;

    if (deviceObjects.has(device.id)) {
      applyDeviceName(device.id, deviceName);
      return;
    }

    // Save device config before registering: Homfy then adds the object name to the same file
    const deviceConfig: HueDeviceConfig = {
      id: device.id,
      displayName: deviceName,
      modelId: device.product_data?.model_id,
      manufacturer: device.product_data?.manufacturer_name,
      productName: device.product_data?.product_name,
      services: device.services ?? [],
    };
    plugin.config.save(objectId, { ...plugin.config.load<Record<string, unknown>>(objectId), ...deviceConfig });

    const obj = plugin.registerObject(objectId, { name: deviceName });
    const entry = { handle: obj, objectId, name: deviceName };
    deviceObjects.set(device.id, entry);

    obj.onDisplayNameSet(async (name) => {
      if (!bridgeConfig) throw new Error("Not paired with a Hue bridge");
      await clipPut(bridgeConfig.host, bridgeConfig.appKey, "device", device.id, { metadata: { name } });
      const oldName = entry.name;
      applyDeviceName(device.id, name);
      plugin.log.info(`${oldName} renamed to ${name}`);
    });

    // Collect button services to decide on prefixing
    const buttonServices: Array<{ rid: string; controlId?: number }> = [];

    // Process each service the device exposes
    for (const svc of device.services ?? []) {
      const resource = allResources.get(svc.rid);
      const serviceType = svc.rtype;

      serviceMap.set(svc.rid, { handle: obj, objectId, type: serviceType, deviceId: device.id });

      switch (serviceType) {
        case "light": {
          obj.defineProperty("on", { type: "boolean", writable: true });
          obj.defineProperty("brightness", { type: "integer", writable: true });
          obj.defineProperty("colorTemperature", { type: "integer", writable: true });
          obj.defineProperty("color", { type: "color", writable: true });

          if (resource) applyLightState(obj, resource);

          obj.onSet("on", async (value) => {
            if (!bridgeConfig) return;
            try {
              await clipPut(bridgeConfig.host, bridgeConfig.appKey, "light", svc.rid, {
                on: { on: value },
              });
              obj.set("on", value as boolean);
              plugin.log.info(`${entry.name} → ${value ? "ON" : "OFF"}`);
            } catch (e) {
              plugin.log.error(`Failed to set ${entry.name} on: ${(e as Error).message}`);
            }
          });

          obj.onSet("brightness", async (value) => {
            if (!bridgeConfig) return;
            try {
              await clipPut(bridgeConfig.host, bridgeConfig.appKey, "light", svc.rid, {
                dimming: { brightness: value },
              });
              obj.set("brightness", value as number);
              plugin.log.info(`${entry.name} → brightness ${value}`);
            } catch (e) {
              plugin.log.error(`Failed to set ${entry.name} brightness: ${(e as Error).message}`);
            }
          });

          obj.onSet("colorTemperature", async (value) => {
            if (!bridgeConfig) return;
            try {
              const mirek = kelvinToMirek(value as number);
              await clipPut(bridgeConfig.host, bridgeConfig.appKey, "light", svc.rid, {
                color_temperature: { mirek },
              });
              obj.set("colorTemperature", value as number);
              plugin.log.info(`${entry.name} → colorTemp ${value}K (${mirek} mirek)`);
            } catch (e) {
              plugin.log.error(`Failed to set ${entry.name} color temp: ${(e as Error).message}`);
            }
          });

          obj.onSet("color", async (value) => {
            if (!bridgeConfig) return;
            try {
              const { x, y, brightness } = hexToXy(value as string);
              await clipPut(bridgeConfig.host, bridgeConfig.appKey, "light", svc.rid, {
                color: { xy: { x, y } },
                dimming: { brightness },
              });
              obj.set("color", value as string);
              plugin.log.info(`${entry.name} → color ${value}`);
            } catch (e) {
              plugin.log.error(`Failed to set ${entry.name} color: ${(e as Error).message}`);
            }
          });

          break;
        }

        case "motion": {
          obj.defineProperty("motion", { type: "boolean", writable: false });
          if (resource) applyMotionState(obj, resource);
          break;
        }

        case "temperature": {
          obj.defineProperty("temperature", { type: "float", writable: false });
          if (resource) applyTemperatureState(obj, resource);
          break;
        }

        case "light_level": {
          obj.defineProperty("lightLevel", { type: "integer", writable: false });
          if (resource) applyLightLevelState(obj, resource);
          break;
        }

        case "button": {
          const controlId = resource?.metadata?.control_id;
          buttonServices.push({ rid: svc.rid, controlId });
          break;
        }

        case "contact": {
          obj.defineProperty("contact", { type: "boolean", writable: false });
          if (resource) applyContactState(obj, resource);
          break;
        }

        case "device_power": {
          obj.defineProperty("batteryLevel", { type: "integer", writable: false });
          if (resource) applyDevicePowerState(obj, resource);
          break;
        }
      }
    }

    // Define button events — use prefix if multiple buttons
    if (buttonServices.length > 0) {
      deviceButtons.set(device.id, buttonServices);
      const multi = buttonServices.length > 1;

      for (const btn of buttonServices) {
        const prefix = multi ? `button${btn.controlId ?? 0}` : "";
        for (const evtName of BUTTON_EVENT_NAMES) {
          const fullName = prefix ? `${prefix}.${evtName}` : evtName;
          obj.defineEvent(fullName);
        }
        // Update serviceMap for button dispatch
        serviceMap.set(btn.rid, { handle: obj, objectId, type: "button", deviceId: device.id });
      }
    }

    plugin.log.info(`Registered ${objectId} (${deviceName}) — ${(device.services ?? []).length} service(s)`);
  };

  // ── SSE event handler ──────────────────────────────────

  const handleSseEvents = (events: SseEvent[]) => {
    for (const event of events) {
      for (const resource of event.data) {
        if (resource.type === "device" && resource.metadata?.name) {
          applyDeviceName(resource.id, resource.metadata.name);
          continue;
        }
        const mapping = serviceMap.get(resource.id);
        if (!mapping) continue;

        const { handle: obj, type, deviceId } = mapping;

        switch (type) {
          case "light":
            applyLightState(obj, resource);
            break;
          case "motion":
            applyMotionState(obj, resource);
            break;
          case "temperature":
            applyTemperatureState(obj, resource);
            break;
          case "light_level":
            applyLightLevelState(obj, resource);
            break;
          case "contact":
            applyContactState(obj, resource);
            break;
          case "device_power":
            applyDevicePowerState(obj, resource);
            break;
          case "button": {
            if (!resource.button?.button_report?.event) break;
            const eventName = BUTTON_EVENT_MAP[resource.button.button_report.event];
            if (!eventName) break;

            // Determine if prefixing is needed
            const buttons = deviceButtons.get(deviceId);
            const multi = buttons && buttons.length > 1;
            const controlId = resource.metadata?.control_id ?? 0;
            const prefix = multi ? `button${controlId}` : "";
            const fullName = prefix ? `${prefix}.${eventName}` : eventName;
            obj.emitEvent(fullName);
            break;
          }
        }
      }
    }
  };

  // ── Full sync from bridge ──────────────────────────────

  // Resource types we need for building the full picture
  const RESOURCE_TYPES = [
    "device",
    "light",
    "motion",
    "temperature",
    "light_level",
    "button",
    "contact",
    "device_power",
  ];

  const fullSync = async () => {
    if (!bridgeConfig) return;
    const { host, appKey } = bridgeConfig;

    try {
      // Fetch each resource type in parallel
      const results = await Promise.allSettled(RESOURCE_TYPES.map((type) => clipGet(host, appKey, type)));

      // Index all resources by UUID
      const resourceMap = new Map<string, HueResource>();
      const devices: HueResource[] = [];

      for (let i = 0; i < results.length; i++) {
        const result = results[i];
        if (result.status === "rejected") {
          plugin.log.warn(`Failed to fetch ${RESOURCE_TYPES[i]}: ${result.reason}`);
          continue;
        }
        const response = result.value;
        if (response.errors?.length) {
          plugin.log.warn(
            `CLIP errors for ${RESOURCE_TYPES[i]}: ${response.errors.map((e) => e.description).join(", ")}`,
          );
        }
        for (const r of response.data) {
          resourceMap.set(r.id, r);
          if (r.type === "device") devices.push(r);
        }
      }

      // Register each device (skipping the bridge itself)
      for (const device of devices) {
        if (device.product_data?.model_id === "BSB002" || device.product_data?.model_id === "BSB003") continue;
        setupDevice(device, resourceMap);
      }

      plugin.log.info(`Synced ${deviceObjects.size} device(s) from bridge`);
    } catch (e) {
      plugin.log.error(`Full sync failed: ${(e as Error).message}`);
    }
  };

  // ── SSE connection management ──────────────────────────

  const startSse = () => {
    if (!bridgeConfig || sseConnection) return;

    sseConnection = connectSse(
      bridgeConfig.host,
      bridgeConfig.appKey,
      handleSseEvents,
      (err) => plugin.log.error(`SSE error: ${err.message}`),
      () => {
        plugin.log.warn("SSE disconnected, reconnecting in 5s");
        sseConnection = null;
        setTimeout(startSse, 5000);
      },
    );

    plugin.log.info("SSE event stream connected");
  };

  // ── Discovery ─────────────────────────────────────────

  const discoverBridge = async (): Promise<string | null> => {
    // 1. Try mDNS
    try {
      const bonjour = new Bonjour();
      const found = await new Promise<string | null>((resolve) => {
        let result: string | null = null;
        const browser = bonjour.find({ type: "hue" }, (service) => {
          const addr = service.referer?.address ?? service.addresses?.[0];
          if (addr) result = addr;
        });
        setTimeout(() => {
          browser.stop();
          bonjour.destroy();
          resolve(result);
        }, 5000);
      });
      if (found) return found;
    } catch {
      // mDNS failed, try cloud
    }

    // 2. Try meethue.com cloud discovery
    try {
      const res = await fetch("https://discovery.meethue.com/", {
        signal: AbortSignal.timeout(5000),
      });
      const bridges = (await res.json()) as Array<{
        id: string;
        internalipaddress: string;
        port?: number;
      }>;
      if (bridges.length > 0) return bridges[0].internalipaddress;
    } catch {
      // cloud discovery failed
    }

    return null;
  };

  const attemptPairing = async (host: string): Promise<boolean> => {
    try {
      const appKey = await registerApp(host);
      bridgeConfig = { host, appKey };
      plugin.config.save("_bridge", bridgeConfig);
      configObject.set("config.paired", true);
      plugin.log.info(`Paired with Hue bridge at ${host}`);
      return true;
    } catch (e) {
      const msg = (e as Error).message;
      if (msg.includes("link button not pressed")) {
        plugin.log.info("Press the link button on the Hue bridge to pair...");
      } else {
        plugin.log.warn(`Pairing failed: ${msg}`);
      }
      return false;
    }
  };

  // ── Startup ─────────────────────────────────────────────

  const start = async () => {
    // If not yet paired, discover and try to pair
    if (!bridgeConfig) {
      const host = bridgeHost || (await discoverBridge());
      if (!host) {
        plugin.log.warn("No Hue bridge found. Set config.bridgeHost manually or ensure bridge is on the network.");
        return;
      }

      if (bridgeHost !== host) {
        bridgeHost = host;
        configObject.set("config.bridgeHost", host);
        savePluginConfig();
      }

      plugin.log.info(`Found Hue bridge at ${host}, attempting to pair...`);

      // Retry pairing a few times (user may need to press link button)
      let paired = false;
      for (let attempt = 0; attempt < 6; attempt++) {
        paired = await attemptPairing(host);
        if (paired) break;
        await new Promise((resolve) => setTimeout(resolve, 5000));
      }

      if (!paired) {
        plugin.log.error("Failed to pair with Hue bridge after 30s. Restart plugin to retry.");
        return;
      }
    }

    // Full sync from bridge
    await fullSync();

    // Start SSE for real-time updates
    startSse();

    // Periodic full sync as a safety net
    pollTimer = setInterval(fullSync, pollingInterval);
  };

  start();

  // ── Config handlers ─────────────────────────────────────

  configObject.onSet("config.pollingInterval", (value) => {
    pollingInterval = value as number;
    savePluginConfig();
    configObject.set("config.pollingInterval", value);
    if (pollTimer) clearInterval(pollTimer);
    pollTimer = setInterval(fullSync, pollingInterval);
    plugin.log.info(`Polling interval changed to ${pollingInterval}ms`);
  });

  configObject.onSet("config.bridgeHost", (value) => {
    bridgeHost = value as string;
    savePluginConfig();
    configObject.set("config.bridgeHost", value);
    plugin.log.info(`Bridge host set to ${bridgeHost} (takes effect on next reload)`);
  });

  // ── Cleanup ─────────────────────────────────────────────

  plugin.on("stop", async () => {
    sseConnection?.close();
    if (pollTimer) clearInterval(pollTimer);
    plugin.log.info("Hue plugin stopped");
  });
}

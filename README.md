# Web Bluetooth Proxy

The Web Bluetooth Proxy (`webbluetooth-proxy`) is a web application that forwards [GATT](https://learn.adafruit.com/introduction-to-bluetooth-low-energy/gatt) operations between BLE peripherals and MQTT. The Web Bluetooth Proxy is available on [duranda.github.io/webbluetooth-proxy](https://duranda.github.io/webbluetooth-proxy/).

## Compatible browsers

This project runs on browsers [compatible with the Web Bluetooth API](https://github.com/WebBluetoothCG/web-bluetooth/blob/master/implementation-status.md).

### Chrome

- In **Chrome OS, Android, & Mac**, the GATT Communication API is shipped without any flag.
- **Windows** requires Chrome 70 (available in [Canary](https://www.google.com/chrome/canary/)). The chrome://flags/#enable-experimental-web-platform-features flag must be enabled.
- **Linux** requires Kernel 3.19+ and [BlueZ](http://www.bluez.org/) 5.41+ installed. The chrome://flags/#enable-experimental-web-platform-features flag must be enabled.

## Connecting to broker

The proxy is able to connect to WebSocket (`ws://`) or WebSocket Secure (`wss://`) compatible MQTT brokers.

> This project uses [MQTT.js](https://github.com/mqttjs/MQTT.js).

## Topics

GATT messages are forwarded from/to the MQTT broker using the following scheme:

| type       | topic                                                     |
| ---------- | --------------------------------------------------------- |
| read request | `{device_uri}/{service_uuid}/{characteristic_uuid}/Get` |
| write request | `{device_uri}/{service_uuid}/{characteristic_uuid}/Set` |
| read result or notification | `{device_uri}/{service_uuid}/{characteristic_uuid}` |
| connection | `{device_uri}/connected`                                  |
| GATT inventory request | `{device_uri}/meta/gatt/Get` |
| GATT inventory response | `{device_uri}/meta/gatt` |
| proxy diagnostics | `{device_uri}/diagnostic` |

Subscribe to the response topic before publishing `read` as plaintext with QoS 0 and retain disabled. Keep the proxy open in Bluefy with the watch connected. The proxy publishes `/connected` with `true` after GATT discovery and MQTT acknowledgment of its `Get` subscription. If requests time out, inspect `/diagnostic` for subscription or discovery failures. The inventory covers the services exposed to the browser through the current BLE connection.

## Read-only OpenWearOTA detection over MQTT

Run this on a computer with Python 3.10+ and Internet access. The phone handles Bluetooth. The computer and phone can use different networks.

```sh
python -m pip install "paho-mqtt>=2,<3" "bleak>=3.1,<4" openwearota
python detect_mqtt.py
```

Enter the WSS broker URL, MQTT credentials and the Device ID shown on the phone. The script lists the services and characteristics, runs OpenWearOTA's UUID-based family detection and reads the Firmware Revision if available. `UNKNOWN` means the returned services did not match the detector's supported fingerprints.

Python callers can use `BleakClient(device_id, backend=MqttGattBackend, broker=..., username=..., password=...)` with `MqttGattBackend` from `detect_mqtt`. The backend supports discovery and characteristic reads. It uses proxy UUIDs and synthetic Bleak handles. The MQTT protocol uses the same topic for reads and notifications, so leave notifications off on a characteristic while reading it with this client.

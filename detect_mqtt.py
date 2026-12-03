"""Read-only OpenWearOTA chipset detection through Web Bluetooth Proxy v3.
Install: python -m pip install "paho-mqtt>=2,<3" openwearota
Run: python detect_mqtt.py
No BLE writes, firmware updates, or local Bluetooth adapter required.
"""
import getpass
import json
import threading
import sys
from urllib.parse import urlsplit

import paho.mqtt.client as mqtt
from openwearota.detect import detect_chip_family, detect_shb_slb_mode, FAMILY_NAMES

def main():
    address = input("EMQX host (or wss URL): ").strip()
    url = urlsplit(address if "://" in address else "wss://" + address)
    if url.scheme != "wss" or not url.hostname or url.username or url.password:
        raise ValueError("Enter a WSS broker address, without credentials.")
    username = input("MQTT username: ").strip()
    password = getpass.getpass("MQTT password: ")
    device = input("Device ID (before /connected): ").strip()
    if not device or any(c in device for c in "/+#"):
        raise ValueError("Invalid device ID")
    result_topic = device + "/meta/gatt"
    diagnostic_topic = device + "/diagnostic"
    ready = threading.Event()
    received = threading.Event()
    errors = []
    inventory = []
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, transport="websockets",
                         protocol=mqtt.MQTTv311)
    client.username_pw_set(username, password)
    client.tls_set()
    client.ws_set_options(path=url.path or "/mqtt")

    def on_connect(c, userdata, flags, reason_code, properties):
        if reason_code.is_failure:
            errors.append("MQTT connection refused: " + str(reason_code))
            ready.set()
            return
        status, _ = c.subscribe(result_topic, qos=0)
        if status != mqtt.MQTT_ERR_SUCCESS:
            errors.append("Subscription request failed: " + str(status))
            ready.set()

    def on_subscribe(c, userdata, mid, reason_codes, properties):
        if any(rc.is_failure for rc in reason_codes):
            errors.append("MQTT subscription denied: " + str(reason_codes))
        ready.set()

    def on_message(c, userdata, message):
        if message.topic == result_topic and not message.retain:
            try:
                data = json.loads(message.payload)
                if data.get("id") != device or not isinstance(data.get("services"), list):
                    return
                inventory.append(data)
                received.set()
            except (ValueError, TypeError, AttributeError):
                pass

    client.on_connect = on_connect
    client.on_subscribe = on_subscribe
    client.on_message = on_message
    client.connect(url.hostname, url.port or 8084, keepalive=60)
    client.loop_start()
    try:
        if not ready.wait(20):
            raise TimeoutError("No MQTT connection/subscription acknowledgement")
        if errors:
            raise RuntimeError(errors[0])
        publication = client.publish(result_topic + "/Get", b"read", qos=0, retain=False)
        publication.wait_for_publish(timeout=10)
        if not publication.is_published():
            raise RuntimeError("MQTT request was not sent")
        if not received.wait(30):
            raise TimeoutError("No GATT inventory. Keep Bluefy v3 open and reconnect T55; check diagnostic messages in MQTTX.")
        data = inventory[0]
        services = {str(s["uuid"]).lower() for s in data["services"]}
        chars = {str(c["uuid"]).lower() for s in data["services"] for c in s.get("characteristics", [])}
        print(json.dumps(data, indent=2, ensure_ascii=False))
        family = detect_chip_family(services)
        print("\nOpenWearOTA family:", FAMILY_NAMES.get(family, family) if family else "UNKNOWN")
        if family == "shb_slb":
            print("Mode:", detect_shb_slb_mode(chars))
        if not family:
            print("No known OTA service in this browser-visible inventory. Chipset and OTA mode remain unconfirmed.")
        print("Read-only detection complete. No firmware was written.")
    finally:
        client.disconnect()
        client.loop_stop()

if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print("ERROR:", exc, file=sys.stderr)
        sys.exit(1)

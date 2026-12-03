"""Read a Web Bluetooth Proxy over WSS using a read-only Bleak backend."""

import asyncio
import getpass
import json
import re
import sys
from urllib.parse import urlsplit

import paho.mqtt.client as mqtt
from bleak import BleakClient
from bleak.backends.characteristic import BleakGATTCharacteristic
from bleak.backends.client import BaseBleakClient
from bleak.backends.service import BleakGATTService, BleakGATTServiceCollection
from bleak.exc import BleakError
from openwearota.detect import FAMILY_NAMES, detect_chip_family, detect_shb_slb_mode
from openwearota.uart import detect_uart_service


class MqttGattBackend(BaseBleakClient):
    """Use the Device ID from the phone as the address for BleakClient."""

    def __init__(self, address_or_ble_device, *, broker, username, password, **kwargs):
        super().__init__(address_or_ble_device, **kwargs)
        url = urlsplit(broker if "://" in broker else "wss://" + broker)
        if (url.scheme != "wss" or not url.hostname or url.username is not None
                or url.password is not None or url.query or url.fragment):
            raise ValueError("Enter a WSS broker address without credentials, query or fragment.")
        if not re.fullmatch(r"[A-Za-z0-9_-]+", self.address):
            raise ValueError("Use the Device ID shown on the phone.")
        self._host = url.hostname
        self._port = url.port or 8084
        self._inventory_topic = f"{self.address}/meta/gatt"
        self._connected_topic = f"{self.address}/connected"
        self._mqtt = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2, transport="websockets",
            protocol=mqtt.MQTTv311, clean_session=True, reconnect_on_failure=False,
        )
        self._mqtt.username_pw_set(username, password)
        self._mqtt.tls_set()
        self._mqtt.ws_set_options(path=url.path or "/mqtt")
        self._mqtt.on_connect = self._on_connect
        self._mqtt.on_connect_fail = self._on_connect_fail
        self._mqtt.on_disconnect = self._on_disconnect
        self._mqtt.on_subscribe = self._on_subscribe
        self._mqtt.on_message = self._on_message
        self._started = False
        self._subscriptions = set()
        self._subacks = {}
        self._reply = None
        self._request_lock = asyncio.Lock()
        self.inventory = None

    @property
    def is_connected(self):
        return self.services is not None

    @property
    def name(self):
        return (self.inventory or {}).get("name") or self.address

    @property
    def mtu_size(self):
        raise BleakError("The proxy does not report the BLE MTU.")

    def _on_connect(self, _client, _userdata, _flags, reason, _properties):
        error = BleakError(f"MQTT connection refused: {reason}") if reason.is_failure else None
        self._loop.call_soon_threadsafe(self._finish, self._connack, None, error)

    def _on_connect_fail(self, _client, _userdata):
        self._loop.call_soon_threadsafe(
            self._finish, self._connack, None, BleakError("Could not connect to the WSS broker.")
        )

    def _on_disconnect(self, _client, _userdata, _flags, reason, _properties):
        self._loop.call_soon_threadsafe(self._link_lost, f"MQTT disconnected: {reason}")

    def _on_subscribe(self, _client, _userdata, mid, reasons, _properties):
        self._loop.call_soon_threadsafe(self._subscription_result, mid, reasons)

    def _on_message(self, _client, _userdata, message):
        if not message.retain:
            self._loop.call_soon_threadsafe(self._handle_message, message.topic, message.payload)

    @staticmethod
    def _finish(future, value=None, error=None):
        if not future.done():
            if error is None:
                future.set_result(value)
            else:
                future.set_exception(error)

    def _subscription_result(self, mid, reasons):
        future = self._subacks.get(mid)
        if future is not None:
            self._finish(future, reasons)

    def _link_lost(self, message):
        if not self._started:
            return
        was_connected = self.is_connected
        self.services = None
        error = BleakError(message)
        self._link_error = error
        self._finish(self._connack, error=error)
        for future in self._subacks.values():
            self._finish(future, error=error)
        if self._reply is not None:
            self._finish(self._reply[1], error=error)
        if was_connected and self._disconnected_callback is not None:
            self._disconnected_callback()

    def _handle_message(self, topic, payload):
        if not self._started:
            return
        if topic == self._connected_topic and payload == b"false":
            self._link_lost("The phone reported that BLE disconnected.")
        elif self._reply is not None and topic == self._reply[0]:
            self._finish(self._reply[1], payload)

    async def _subscribe(self, *topics):
        pending = [topic for topic in topics if topic not in self._subscriptions]
        if not pending:
            return
        status, mid = self._mqtt.subscribe([(topic, 0) for topic in pending])
        if status != mqtt.MQTT_ERR_SUCCESS:
            raise BleakError(f"MQTT subscribe failed: {status}")
        future = self._loop.create_future()
        self._subacks[mid] = future
        try:
            reasons = await asyncio.wait_for(future, timeout=self._timeout)
        finally:
            del self._subacks[mid]
        if len(reasons) != len(pending):
            raise BleakError("MQTT returned an unexpected SUBACK.")
        denied = [topic for topic, reason in zip(pending, reasons) if reason.is_failure]
        if denied:
            raise BleakError("MQTT subscription denied: " + ", ".join(denied))
        self._subscriptions.update(pending)

    async def _read(self, response_topic):
        async with self._request_lock:
            if self._link_error is not None:
                raise self._link_error
            await self._subscribe(response_topic)
            future = self._loop.create_future()
            self._reply = (response_topic, future)
            try:
                result = self._mqtt.publish(response_topic + "/Get", b"read", qos=0, retain=False)
                if result.rc != mqtt.MQTT_ERR_SUCCESS:
                    raise BleakError(f"MQTT publish failed: {result.rc}")
                return await asyncio.wait_for(future, timeout=self._timeout)
            except asyncio.TimeoutError as error:
                raise BleakError(f"No reply on {response_topic}. Check Bluefy and the proxy diagnostics.") from error
            finally:
                self._reply = None

    async def connect(self, pair=False, **kwargs):
        if pair:
            raise BleakError("Pair the watch on the phone before opening the MQTT client.")
        if self.is_connected:
            return
        if self._started:
            raise BleakError("Disconnect this MQTT session before reconnecting.")
        self._loop = asyncio.get_running_loop()
        self._link_error = None
        self._connack = self._loop.create_future()
        self._mqtt.connect_async(self._host, self._port, keepalive=60)
        status = self._mqtt.loop_start()
        if status != mqtt.MQTT_ERR_SUCCESS:
            raise BleakError(f"Could not start the MQTT loop: {status}")
        self._started = True
        try:
            await asyncio.wait_for(self._connack, timeout=self._timeout)
            await self._subscribe(self._connected_topic, self._inventory_topic)
            self.inventory = json.loads(await self._read(self._inventory_topic))
            if self._link_error is not None:
                raise self._link_error
            self.services = self._make_services(self.inventory)
        except BaseException:
            await self.disconnect()
            raise

    def _make_services(self, inventory):
        if inventory["id"] != self.address:
            raise BleakError("GATT inventory came from a different device.")
        services = BleakGATTServiceCollection()
        handle = 1
        for entry in inventory["services"]:
            service = BleakGATTService(None, handle, entry["uuid"].lower())
            services.add_service(service)
            for item in entry["characteristics"]:
                handle += 1
                props = [
                    "write-without-response" if prop == "writeWithoutResponse" else prop
                    for prop in item["properties"]
                ]
                services.add_characteristic(BleakGATTCharacteristic(
                    None, handle, item["uuid"].lower(), props, lambda: 20, service
                ))
            handle += 1
        return services

    async def disconnect(self):
        self.services = None
        self.inventory = None
        if self._started:
            self._link_lost("The MQTT GATT client disconnected.")
            self._started = False
            self._mqtt.disconnect()
            await asyncio.to_thread(self._mqtt.loop_stop)
            self._subscriptions.clear()

    async def read_gatt_char(self, characteristic, **kwargs):
        if not self.is_connected:
            raise BleakError("The MQTT GATT client is disconnected.")
        if "read" not in characteristic.properties:
            raise BleakError(f"Characteristic {characteristic.uuid} is not readable.")
        return bytearray(await self._read(
            f"{self.address}/{characteristic.service_uuid}/{characteristic.uuid}"
        ))

    async def _unsupported(self, *args, **kwargs):
        raise BleakError("The MQTT backend supports GATT discovery and characteristic reads only.")

    pair = unpair = read_gatt_descriptor = write_gatt_char = write_gatt_descriptor = _unsupported
    start_notify = stop_notify = _unsupported


async def main():
    broker = input("EMQX host or wss URL: ").strip()
    username = input("MQTT username: ").strip()
    password = getpass.getpass("MQTT password: ")
    device = input("Device ID (before /connected): ").strip()
    async with BleakClient(
        device, backend=MqttGattBackend, broker=broker, username=username, password=password
    ) as client:
        services = {service.uuid for service in client.services}
        print(f"Device: {client.name}")
        for service in client.services:
            print(f"{service.uuid} ({service.description})")
            for characteristic in service.characteristics:
                print(f"  {characteristic.uuid} [{', '.join(characteristic.properties)}]")
        family = detect_chip_family(services)
        print("OpenWearOTA family:", FAMILY_NAMES[family] if family else "UNKNOWN")
        if family == "shb_slb":
            print("Mode:", detect_shb_slb_mode({
                characteristic.uuid
                for service in client.services
                for characteristic in service.characteristics
            }))
        print("OpenWearOTA UART UUID:", "present" if detect_uart_service(services) else "absent")
        firmware = client.services.get_characteristic("2a26")
        if firmware is not None:
            value = await client.read_gatt_char(firmware)
            print("Firmware:", value.decode("utf-8", errors="replace"))


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (BleakError, OSError, ValueError, KeyError, TypeError, TimeoutError) as error:
        print("ERROR:", error, file=sys.stderr)
        sys.exit(1)

let bleBtn = document.getElementById("ble-scan");
let modalBtn = document.getElementById('connect-modal');
let cancelBtn = document.getElementById('cancel');
let connectForm = document.getElementById('connect-form');
let deviceGrid = document.getElementById("device-grid");

Buffer = Buffer.Buffer;
let client = undefined;

let deviceMap = {}
const gattCache = {};
const gattInventory = {};
const subscriptions = new Map();
const gattOperations = new Map();
const diagnosticPanel = document.createElement('pre');
diagnosticPanel.style.cssText = 'white-space:pre-wrap;overflow-wrap:anywhere;margin:1em 0;padding:1em;background:#f1f1f1;color:#222';
diagnosticPanel.textContent = 'T55 diagnostics v4: ready';
deviceGrid.parentNode.insertBefore(diagnosticPanel, deviceGrid);
function diagnostic(id, message) {
  const line = String(message);
  diagnosticPanel.textContent = (diagnosticPanel.textContent + '\n' + line).slice(-5000);
  if (client && client.connected && id) client.publish(id + '/diagnostic', line);
}
function subscribeDevice(id) {
  const connection = client;
  if (!connection?.connected || !deviceMap[id]?.gatt.connected || !gattInventory[id] || subscriptions.has(id)) return;
  const subscription = {};
  subscriptions.set(id, subscription);
  const readTopic = id + '/+/+/Get';
  connection.subscribe([readTopic, id + '/+/+/Set'], (error, grants, packet) => {
    if (connection !== client || subscriptions.get(id) !== subscription) return;
    diagnostic(id, error ? 'Subscribe failed: ' + error.message : 'MQTT subscription: ' + JSON.stringify(grants));
    // MQTT.js returns the broker's reason codes in the packet if any topic was denied.
    const readGranted = error ? packet?.granted?.[0] === 0 :
      grants?.some(grant => grant.topic === readTopic && grant.qos === 0);
    if (!readGranted) {
      diagnostic(id, 'MQTT Get subscription was not granted: ' + readTopic);
      return;
    }
    connection.publish(id + '/meta/gatt', JSON.stringify(gattInventory[id]));
    connection.publish(id + '/connected', 'true');
  });
}
function queueGatt(id, operation) {
  const inventory = gattInventory[id];
  const previous = gattOperations.get(id) || Promise.resolve();
  const pending = previous.then(() => {
    if (!inventory || inventory !== gattInventory[id] || !deviceMap[id]?.gatt.connected) {
      throw new Error('The BLE connection changed before the operation');
    }
    return operation();
  });
  // Let the next request run even when the current request fails.
  const tail = pending.then(() => {}, () => {});
  gattOperations.set(id, tail);
  tail.then(() => {
    if (gattOperations.get(id) === tail) gattOperations.delete(id);
  });
  return pending;
}
function normalizeUuid(uuid) {
  const v = String(uuid).toLowerCase();
  return /^[0-9a-f]{4}$/.test(v) ? '0000' + v + '-0000-1000-8000-00805f9b34fb' : v;
}
function bytes(value) {
  if (ArrayBuffer.isView(value)) return new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
  if (value instanceof ArrayBuffer) return new Uint8Array(value);
  throw new Error('Unsupported GATT value type');
}

modalBtn.addEventListener('click', function() {
  if (client && client.connected) {
    modalBtn.disabled = true;
    client.end(false, () => {
      modalBtn.disabled = false;
      modalBtn.value = 'Connect';
    });
  }
  else {
    document.getElementById('connect-dialog').showModal();
    document.querySelector('.error').message = '';
  }
});

document.getElementById('anonymous').addEventListener('change', e => {
  let checked = e.target.checked;
  document.getElementById('username').disabled = checked;
  document.getElementById('password').disabled = checked;
});

connectForm.addEventListener('submit', e => {
  e.preventDefault();
  let opts = new FormData(connectForm);
  let url = document.getElementById('broker-url').value;
  const connection = mqtt.connect(url, {
    username: opts.get('username'), password: opts.get('password'), resubscribe: false
  });
  client = connection;
  subscriptions.clear();
  modalBtn.disabled = true;
  connection.on('connect', () => {
    if (client !== connection) return;
    console.log('Connected to MQTT server!')
    document.getElementById('connect-dialog').close();
    modalBtn.disabled = false;
    modalBtn.value = 'Disconnect';
    for (const deviceUri of Object.keys(deviceMap)) subscribeDevice(deviceUri);
  });
  connection.on('close', () => {
    if (client === connection) subscriptions.clear();
  });
  connection.on('message', (topic, message, packet) => {
    if (client === connection) onMessage(topic, message, packet);
  });
  connection.on('error', e => {
    if (client !== connection) return;
    console.log(e);
    let error = document.querySelector('.error');
    error.textContent = e.message;
    modalBtn.disabled = false;
  });
});

cancelBtn.addEventListener('click', function() {
  document.getElementById('connect-dialog').close();
});

function onMessage(topic, message, packet) {
  // Never replay a retained command to a physical device.
  if (packet && packet.retain) return;
  // message is Buffer
  const parts = topic.split('/');
  if (parts.length !== 4) return;
  const [deviceUri, serviceUUID, characteristicUUID, action] = parts;
  const device = deviceMap[deviceUri];
  const connection = client;
  const subscription = subscriptions.get(deviceUri);
  if (!['Get', 'Set'].includes(action)) return;
  diagnostic(deviceUri, 'Received ' + action + ' ' + characteristicUUID);
  if (!device || !device.gatt.connected) {
    diagnostic(deviceUri, 'BLE device is not connected');
    return;
  }
  if (serviceUUID === 'meta' && characteristicUUID === 'gatt' && action === 'Get') {
    if (!gattInventory[deviceUri]) {
      diagnostic(deviceUri, 'GATT inventory not ready; reconnect BLE or retry');
      return;
    }
    connection.publish(deviceUri + '/meta/gatt', JSON.stringify(gattInventory[deviceUri]));
    return;
  }
  const serviceId = normalizeUuid(serviceUUID);
  const characteristicId = normalizeUuid(characteristicUUID);
  queueGatt(deviceUri, async () => {
    if (connection !== client || !connection.connected || subscriptions.get(deviceUri) !== subscription) {
      throw new Error('The MQTT session changed before the operation');
    }
    const cached = gattCache[deviceUri]?.[serviceId + '/' + characteristicId];
    const characteristic = cached || await device.gatt.getPrimaryService(serviceId)
      .then(service => service.getCharacteristic(characteristicId));
    if (action === 'Set') {
      if (characteristic.properties.write && characteristic.writeValueWithResponse) return characteristic.writeValueWithResponse(message);
      if (characteristic.properties.writeWithoutResponse && characteristic.writeValueWithoutResponse) return characteristic.writeValueWithoutResponse(message);
      return characteristic.writeValue(message);
    }
    const data = bytes(await characteristic.readValue());
    diagnostic(deviceUri, 'Read OK: ' + data.length + ' bytes; hex=' + Array.from(data, b => b.toString(16).padStart(2, '0')).join(' '));
    if (connection === client && connection.connected && subscriptions.get(deviceUri) === subscription) {
      connection.publish(`${deviceUri}/${serviceUUID}/${characteristicUUID}`, Buffer.from(data));
    }
  }).catch(error => {
    console.error(error);
    diagnostic(deviceUri, `${action} failed (${characteristicUUID}): ${error.message || error}`);
  });
}

function createSwitch(root){
  let label = Object.assign(document.createElement("label"), {className:'switch'});
  let input = Object.assign(document.createElement("input"), {type:'checkbox'});
  let span = Object.assign(document.createElement("span"), {className:'slider round'});

  label.appendChild(input)
  label.appendChild(span)
  root.appendChild(label)

  return input
}

function createDeviceElement(characteristics, deviceUri){
  let sUl = document.createElement("UL");
  for (var service in characteristics) {
    let sLi = document.createElement("LI");
    sLi.appendChild(document.createTextNode(service));
    sUl.appendChild(sLi);
    let cUl = document.createElement("UL");
    sUl.appendChild(cUl);
    characteristics[service].forEach(characteristic => {
      let cLi = document.createElement("LI");
      cLi.appendChild(document.createTextNode(characteristic.uuid));

      let input = Object.assign(document.createElement("input"),{
        type:'checkbox', checked:characteristic.properties.read, disabled:true});
      let label = Object.assign(document.createElement("label"), {className:'label-inline'});
      label.appendChild(input);
      label.appendChild(document.createTextNode("read"));
      cLi.appendChild(label);

      input = Object.assign(document.createElement("input"),{
        type:'checkbox', checked:characteristic.properties.write || characteristic.properties.writeWithoutResponse, disabled:true});
      label = Object.assign(document.createElement("label"), {className:'label-inline'});
      label.appendChild(input);
      label.appendChild(document.createTextNode("write"));
      cLi.appendChild(label);

      input = Object.assign(document.createElement("input"),{
        type:'checkbox', checked:false, disabled:!characteristic.properties.notify});
      input.onclick = handleCharacteristic.bind(input, characteristic);
      label = Object.assign(document.createElement("label"), {className:'label-inline'});
      label.appendChild(input);
      label.appendChild(document.createTextNode("notify"));
      cLi.appendChild(label);

      if (characteristic.properties.read) {
        const readButton = document.createElement('button');
        readButton.type = 'button';
        readButton.textContent = 'Read now';
        readButton.onclick = async event => {
          event.stopPropagation();
          try {
            const data = bytes(await queueGatt(deviceUri, () => characteristic.readValue()));
            diagnostic(deviceUri, 'Local read OK ' + characteristic.uuid + ': ' + Array.from(data, b => b.toString(16).padStart(2,'0')).join(' '));
            if (client && client.connected) client.publish(deviceUri + '/' + normalizeUuid(service) + '/' + normalizeUuid(characteristic.uuid), Buffer.from(data));
          } catch (error) { diagnostic(deviceUri, 'Local read failed: ' + (error.message || String(error))); }
        };
        cLi.appendChild(readButton);
      }
      cUl.appendChild(cLi);
    });
  }
  return sUl;
}

bleBtn.addEventListener('click', function(event) {
  if (!navigator.bluetooth || !navigator.bluetooth.requestDevice) {
    alert('Web Bluetooth is unavailable. Open this HTTPS page in Bluefy and allow Bluetooth access.');
    return;
  }
  navigator.bluetooth.requestDevice({
    acceptAllDevices: true,
    optionalServices: [
      '0000180a-0000-1000-8000-00805f9b34fb',
      '0000180f-0000-1000-8000-00805f9b34fb',
      '00000001-0000-1000-8000-00805f9b34fb',
      '6e400001-b5a3-f393-e0a9-e50e24dcca9d',
      '0000ae00-0000-1000-8000-00805f9b34fb',
      'f000ffc0-0451-4000-b000-000000000000',
      '00001234-0000-1000-8000-00805f9b34fb',
      '6e40ff01-b5a3-f393-e0a9-e50e24dcca9e',
      '00010203-0405-0607-0809-0a0b0c0d1912',
      '00006287-3c17-d293-8e48-14fe2e4da212',
      '5833ff01-9b8b-5191-6142-22a4536ef123',
      '0000feb3-0000-1000-8000-00805f9b34fb'
    ]
  }).then(device => {
    console.log(device);
    const deviceUri = escape(device.id);
    deviceMap[deviceUri] = device;

    let deviceRow = Object.assign(document.createElement("div"), {className:'row device'});
    deviceGrid.appendChild(deviceRow);

    let identifier = Object.assign(document.createElement("div"), {className:'column column-50'});
    let s = Object.assign(document.createElement("strong"), {style:'padding-right: 1.5em;'});
    let name = document.createTextNode(device.name);
    s.appendChild(name);
    identifier.appendChild(s);
    identifier.appendChild(document.createTextNode(escape(device.id)));
    deviceRow.appendChild(identifier);

    let connect = Object.assign(document.createElement("div"), {className:'column column-10'});
    let connectBtn = createSwitch(connect);
    deviceRow.appendChild(connect);

    let errors = Object.assign(document.createElement("div"), {className:'column column-30'});
    deviceRow.appendChild(errors);

    let collapse = Object.assign(document.createElement("div"), {className:'column column-10'});
    let arrow = Object.assign(document.createElement("ion-icon"), {className:'arrow', name:'ios-arrow-forward'});
    collapse.appendChild(arrow);
    deviceRow.appendChild(collapse);

    deviceRow.addEventListener("click", collapseDevice.bind(deviceRow, arrow));

    let serviceRow = Object.assign(document.createElement("div"), {className:'row service collapsed'});
    deviceGrid.appendChild(serviceRow)

    function disconnected() {
      delete gattCache[deviceUri];
      delete gattInventory[deviceUri];
      deviceRow.classList.remove('connected');
      serviceRow.textContent = '';
      connectBtn.checked = false;
      if (subscriptions.delete(deviceUri) && client?.connected) {
        client.publish(deviceUri + '/connected', 'false');
        client.unsubscribe([deviceUri + '/+/+/Get', deviceUri + '/+/+/Set']);
      }
    }
    device.addEventListener?.('gattserverdisconnected', () => {
      if (!device.gatt.connected) disconnected();
    });

    connectBtn.onclick = async function(){
      connectBtn.disabled = true;
      if (!connectBtn.checked) {
        device.gatt.disconnect();
        disconnected();
        connectBtn.disabled = false;
        return;
      }
      try {
        errors.textContent = '';
        const server = await device.gatt.connect();
        const { characteristics, errors: discoveryErrors } = await getCharacteristics(server);
        if (!device.gatt.connected) throw new Error('BLE disconnected during discovery');
        gattCache[deviceUri] = {};
        Object.entries(characteristics).forEach(([uuid, chars]) => chars.forEach(ch => {
          gattCache[deviceUri][normalizeUuid(uuid) + '/' + normalizeUuid(ch.uuid)] = ch;
        }));
        gattInventory[deviceUri] = {
          name: device.name || null,
          id: deviceUri,
          services: Object.entries(characteristics).map(([uuid, chars]) => ({
            uuid: normalizeUuid(uuid),
            characteristics: chars.map(ch => ({
              uuid: normalizeUuid(ch.uuid),
              properties: ['read','write','writeWithoutResponse','notify','indicate'].filter(p => ch.properties[p])
            }))
          })),
          errors: discoveryErrors
        };
        serviceRow.textContent = '';
        serviceRow.appendChild(createDeviceElement(characteristics, deviceUri));
        diagnostic(deviceUri, 'GATT discovered: ' + Object.keys(characteristics).join(', '));
        deviceRow.classList.add('connected');
        subscribeDevice(deviceUri);
      } catch (error) {
        errors.textContent = error.message || String(error);
        diagnostic(deviceUri, 'BLE connection or discovery failed: ' + errors.textContent);
        if (device.gatt.connected) device.gatt.disconnect();
        disconnected();
      } finally {
        connectBtn.disabled = false;
      }
    };
  }).catch(error => { console.error(error); alert('BLE pairing failed: ' + error.message); });
});

async function getCharacteristics(server) {
  const characteristics = {};
  const errors = [];
  const services = await server.getPrimaryServices();
  for (const service of services) {
    characteristics[service.uuid] = [];
    try {
      characteristics[service.uuid] = await service.getCharacteristics();
    } catch (error) {
      errors.push(service.uuid + ': ' + (error.message || String(error)));
    }
  }
  return { characteristics, errors };
}

function handleCharacteristic(characteristic) {
  if (!this.checked) {
    return characteristic.stopNotifications();
  }
  return characteristic.startNotifications()
  .then(characteristic => {
    characteristic.addEventListener('characteristicvaluechanged', e => {
      const view = e.target.value;
      if (client && client.connected) {
        const deviceUri = escape(characteristic.service.device.id);
        client.publish(deviceUri + '/' + characteristic.service.uuid +
                                   '/' + characteristic.uuid, Buffer.from(view.buffer));
      }
    });
  });
}

function collapseDevice(_, evt) {
  /* Toggle between hiding and showing the active panel */
  let serviceRow = this.nextElementSibling;
  let collapsed = this.classList.toggle("collapsed");
  let arrow = this.querySelector('.arrow');
  arrow.name = collapsed ? "ios-arrow-forward" : "ios-arrow-down";
}

// https://github.com/joaquimserafim/base64-url
function escape (str) {
  return str.replace(/\+/g, '-')
    .replace(/\//g, '_')
    .replace(/=/g, '')
}

# Running `muse-discord` on a Raspberry Pi (or Linux Host)

`muse-discord` is packaged as a hardened `linux/arm64` container:
- Runs as non-root `user: "1000:1000"` (`read_only: true` root filesystem, `cap_drop: [ALL]`, `no-new-privileges:true`, `/tmp` tmpfs).
- Reads `/run/secrets/DISCORD_TOKEN` and `/run/secrets/MUSEGADGET_SDK_TOKEN` natively (or `<NAME>_FILE` / environment variables), keeping credentials out of container `Config.Env`.
- **Zero inbound ports & outbound HTTPS/WSS only**: After one-time BLE pairing, `musegadget` connects strictly outbound over TCP 443 (`https://api.muse.ai` and `wss://hatch.metaaivm.com/v1/noise`) and Discord Gateway WebSocket—no LAN/mDNS discovery or inbound port forwards are needed.

---

## 1. One-Time Muse Bluetooth LE Pairing

Muse gadgets use Bluetooth LE **only once** during initial setup to mint `identity.json` and `pairing.json` using your developer SDK token from `https://gadgets.muse.ai/settings/sdk-tokens`. After pairing, Bluetooth is never touched again.

### Raspberry Pi Host BlueZ Tweaks (Recommended before pairing)
Per [`muse-gadget-sdk`](https://github.com/facebookincubator/muse-gadget-sdk/tree/main/linux):
1. **Android phones** require capping GATT MTU in `/etc/bluetooth/main.conf`:
   ```ini
   [GATT]
   ExchangeMTU = 256
   ```
   Then restart BlueZ: `sudo systemctl restart bluetooth`.
2. **iPhones** require disabling BlueZ's `battery` plugin (`--noplugin=battery` on `bluetoothd`) so iOS does not display an unexpected BLE bond prompt during unbonded gadget setup.

### Pair Using a One-Shot Container on the Pi
Create `./data` (`mkdir -p data && chmod 700 data`), copy [`config.example.yaml`](../config.example.yaml) to `./data/config.yaml`, and run:

```bash
docker run --rm -it \
  --user 0:0 \
  -v /run/dbus/system_bus_socket:/run/dbus/system_bus_socket \
  -v "$(pwd)/data:/data" \
  -e MUSEGADGET_SDK_TOKEN="mgst_..." \
  ghcr.io/anthonybaldwin/muse-discord:latest pair
```

1. Open the **Muse mobile app** -> **Settings** -> **Devices** -> enable **Developer mode**.
2. Tap **Add Device (+)** and pick `MuseGadgetXXXXXX` printed in the terminal.
3. Once `Paired successfully!` appears, restore ownership to `1000:1000`:
   ```bash
   sudo chown -R 1000:1000 data
   ```

*(Alternatively, pair on any Linux laptop with Bluetooth and copy `identity.json` + `pairing.json` into `./data/musegadget/`.)*

---

## 2. Start the Container

Place your Discord bot token and Muse SDK token in `./secrets/DISCORD_TOKEN` and `./secrets/MUSEGADGET_SDK_TOKEN` (or pass via environment variables in an override file), edit `./data/config.yaml`, and start with Docker Compose:

```bash
docker compose up -d
```

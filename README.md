Decode Meshtastic packets on MQTT, encrypted and from all topics, and publish json on standard topics.

### Docker

Clone this repo and then add this to your `docker-compose.yml` file:

```yaml
  meshtastic-mqtt-json:
    build: ./meshtastic-mqtt-json
    container_name: meshtastic-mqtt-json
    environment:
      - MQTT_SERVER=mqtt.example.com
      - MQTT_PORT=1883
      - MQTT_USER=user
      - MQTT_PASSWORD=pass
      - MQTT_TOPIC=msh/#
    restart: unless-stopped
  ```

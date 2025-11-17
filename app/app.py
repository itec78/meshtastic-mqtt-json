try:
    from meshtastic.protobuf import mesh_pb2, mqtt_pb2, portnums_pb2, telemetry_pb2, storeforward_pb2, paxcount_pb2, admin_pb2, remote_hardware_pb2, powermon_pb2
    from meshtastic import BROADCAST_NUM
except ImportError:
    from meshtastic import mesh_pb2, mqtt_pb2, portnums_pb2, telemetry_pb2, BROADCAST_NUM

import paho.mqtt.client as mqtt

from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
from cryptography.hazmat.backends import default_backend
import base64
import os
import re
import logging
import google.protobuf
import json
import time
from datetime import datetime
import base64


logging.basicConfig(format="%(asctime)s: %(message)s", level=logging.DEBUG, datefmt="%H:%M:%S")
logging.getLogger("requests").setLevel(logging.WARNING)
logging.getLogger("urllib3").setLevel(logging.WARNING)


class MeshtasticMQTT:
    def __init__(self, conf = {}):

        self.mqtt_broker = conf.get("MqttServer") or "mqtt.meshtastic.org"
        self.mqtt_port = int(conf.get("MqttPort") or "1883")
        self.mqtt_username = conf.get("MqttUser") or "meshdev"
        self.mqtt_password = conf.get("MqttPassword") or "large4cats"
        self.subscribe_topic = conf.get("MqttTopic") or "msh/EU_868/#"

        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="", clean_session=True, userdata=None)
        self.client.on_connect = self.on_connect
        self.client.on_disconnect = self.on_disconnect
        self.client.on_message = self.on_message
        self.dup = {}
        
        self.chankeys = {
            "LongFast": "1PG7OiApB1nwvP+rz05pAQ==",
            "LongSlow": "1PG7OiApB1nwvP+rz05pAQ==",
            "MediumFast": "1PG7OiApB1nwvP+rz05pAQ==",
            "MediumSlow": "1PG7OiApB1nwvP+rz05pAQ==",
            "ShortFast": "1PG7OiApB1nwvP+rz05pAQ==",
            "ShortSlow": "1PG7OiApB1nwvP+rz05pAQ==",
            "LongMod": "1PG7OiApB1nwvP+rz05pAQ==",
            "ShortTurbo": "1PG7OiApB1nwvP+rz05pAQ==",

            "Test": "FVNtESlvjcper4TmMzt4BuL9u8hWj4lrTvCskQqOoHk=",
            "NewsFeed": "FVNtESlvjcper4TmMzt4BuL9u8hWj4lrTvCskQqOoHk=",

            "Abruzzo": "FVNtESlvjcper4TmMzt4BuL9u8hWj4lrTvCskQqOoHk=",
            "Basilicata": "FVNtESlvjcper4TmMzt4BuL9u8hWj4lrTvCskQqOoHk=",
            "Calabria": "FVNtESlvjcper4TmMzt4BuL9u8hWj4lrTvCskQqOoHk=",
            "Campania": "FVNtESlvjcper4TmMzt4BuL9u8hWj4lrTvCskQqOoHk=",
            "Em-Ro": "FVNtESlvjcper4TmMzt4BuL9u8hWj4lrTvCskQqOoHk=",
            "Friuli-VG": "FVNtESlvjcper4TmMzt4BuL9u8hWj4lrTvCskQqOoHk=",
            "Lazio": "FVNtESlvjcper4TmMzt4BuL9u8hWj4lrTvCskQqOoHk=",
            "Liguria": "FVNtESlvjcper4TmMzt4BuL9u8hWj4lrTvCskQqOoHk=",
            "Lombardia": "FVNtESlvjcper4TmMzt4BuL9u8hWj4lrTvCskQqOoHk=",
            "Marche": "FVNtESlvjcper4TmMzt4BuL9u8hWj4lrTvCskQqOoHk=",
            "Molise": "FVNtESlvjcper4TmMzt4BuL9u8hWj4lrTvCskQqOoHk=",
            "Piemonte": "FVNtESlvjcper4TmMzt4BuL9u8hWj4lrTvCskQqOoHk=",
            "Puglia": "FVNtESlvjcper4TmMzt4BuL9u8hWj4lrTvCskQqOoHk=",
            "Sardegna": "FVNtESlvjcper4TmMzt4BuL9u8hWj4lrTvCskQqOoHk=",
            "Sicilia": "FVNtESlvjcper4TmMzt4BuL9u8hWj4lrTvCskQqOoHk=",
            "Toscana": "FVNtESlvjcper4TmMzt4BuL9u8hWj4lrTvCskQqOoHk=",
            "Trentino-AA": "FVNtESlvjcper4TmMzt4BuL9u8hWj4lrTvCskQqOoHk=",
            "Umbria": "FVNtESlvjcper4TmMzt4BuL9u8hWj4lrTvCskQqOoHk=",
            "ValledAosta": "FVNtESlvjcper4TmMzt4BuL9u8hWj4lrTvCskQqOoHk=",
            "Veneto": "FVNtESlvjcper4TmMzt4BuL9u8hWj4lrTvCskQqOoHk=",
            "C-Ticino": "FVNtESlvjcper4TmMzt4BuL9u8hWj4lrTvCskQqOoHk=",
            "SanMarino": "FVNtESlvjcper4TmMzt4BuL9u8hWj4lrTvCskQqOoHk=",
        }



    def start(self):
        self.connect_mqtt()
        self.client.loop_forever()




    def connect_mqtt(self):
        logging.info("connect_mqtt")
        if not self.client.is_connected():
            while True:
                self.client.username_pw_set(self.mqtt_username, self.mqtt_password)
                logging.info(f"Connecting to MQTT broker at {self.mqtt_broker}...")
                try:
                    self.client.connect(self.mqtt_broker, self.mqtt_port, 60)
                    return
                except Exception as err:
                    logging.info(err)
                    time.sleep(10)
                    pass


    def on_connect(self, client, userdata, flags, reason_code, properties):
        if reason_code == 0:
            self.client.subscribe(self.subscribe_topic)
            logging.info(f"Connected to {self.mqtt_broker} on topic {self.subscribe_topic}")

    def on_disconnect(self, client, userdata, flags, reason_code, properties):
        if reason_code != 0:
            logging.info(f"Disconnected from MQTT broker with result code {str(reason_code)}")

    def on_message(self, client, userdata, msg):
        if not re.match("^msh/(.*/)*2/e", msg.topic):
            #gira i json così come sono
            if re.match("^msh/(.*/)*2/json", msg.topic):
                self.client.publish("json/orig", msg.payload)
            return()

        # logging.info("on_message")
        se = mqtt_pb2.ServiceEnvelope()

        try:
            se.ParseFromString(msg.payload)
            mp = se.packet
        except Exception as e:
            logging.debug(f"*** ServiceEnvelope: {str(e)}")
            return
        
        # qui ho from, to, id

        # ignora i pacchetti senza from, to e id
        if not (getattr(mp, "from") and getattr(mp, "to") and getattr(mp, "id")):
            logging.debug(f"*** NO from, to or id: {mp}")
            return

        # trova duplicati
        isdup = self.duplicated(getattr(mp, "id"))


        if mp.HasField("encrypted") and not mp.HasField("decoded"):
            key = self.chankeys.get(se.channel_id)
            if key:
                self.decode_encrypted(mp, key)

        # qui ho portnum
                
        msgjson = google.protobuf.json_format.MessageToDict(se)
        if mp.HasField("decoded"):
            if mp.decoded.portnum in (portnums_pb2.TEXT_MESSAGE_APP, portnums_pb2.RANGE_TEST_APP, portnums_pb2.DETECTION_SENSOR_APP):
                pl = None
                text_payload = mp.decoded.payload.decode("utf-8")
                msgjson["packet"]["decoded"]["payload"] = {"text" : text_payload}
            else:
                try:
                    pl = self.decode_payload(mp)
                    msgjson["packet"]["decoded"]["payload"] = google.protobuf.json_format.MessageToDict(pl)
                except Exception as e:
                    logging.debug(f"*** packet decode failed: {str(e)}")
                    pass
        
        # print ("")
        # print ("Service Envelope:")
        # print (se)
        # print ("")
        # print ("Message Packet:")
        # print (mp)
        
        # pacchetto totalmente decodificato

        # logging.info(msgjson)
        self.client.publish("json/raw", json.dumps(msgjson))
        

        i_topic = msg.topic
        i_short_topic = "/".join(msg.topic.split("/")[:-4])
        i_id = getattr(mp, "id")
        i_from = self.dec2hex(getattr(mp, "from"))
        i_to = self.dec2hex(getattr(mp, "to"))
        i_chan = se.channel_id #questo posso ricavarlo dal topic
        i_gateway = se.gateway_id #questo posso ricavarlo dal topic
        i_hopstart = getattr(mp, "hop_start")
        i_hoplimit = getattr(mp, "hop_limit")
        i_protocol = portnums_pb2.PortNum.Name(mp.decoded.portnum)



        # questa è una prova per aggiungere dati
        msgjsonplus = msgjson.copy()

        # questo cambia l'id dei nodi da dec a hex.
        msgjsonplus["packet"]["from"] = self.dec2hex(msgjsonplus["packet"]["from"])
        msgjsonplus["packet"]["to"] = self.dec2hex(msgjsonplus["packet"]["to"])

        if mp.decoded.portnum == portnums_pb2.NEIGHBORINFO_APP:
            msgjsonplus["packet"]["decoded"]["payload"]["nodeId"] = self.dec2hex(msgjsonplus["packet"]["decoded"]["payload"]["nodeId"])
            try:
                for neighbors in msgjsonplus["packet"]["decoded"]["payload"]["neighbors"]:
                    neighbors["nodeId"] = self.dec2hex(neighbors["nodeId"])
            except Exception as e:
                pass

        if mp.decoded.portnum == portnums_pb2.NODEINFO_APP:
            if msgjsonplus["packet"]["decoded"]["payload"].get("macaddr"):
                msgjsonplus["packet"]["decoded"]["payload"]["macaddr"] = self.base642hex(msgjsonplus["packet"]["decoded"]["payload"]["macaddr"])


        # logging.info(msgjsonplus)
        # logging.info(" - ".join([str(msgjsonplus["packet"]["id"]), msgjsonplus["packet"]["from"], msgjsonplus["packet"]["to"], msgjsonplus["gatewayId"], str(isdup)]))
        logging.info(", ".join(map(str,[i_from, i_to, i_chan, i_gateway, i_id, i_short_topic, i_protocol, isdup, i_hopstart, i_hoplimit, i_hopstart - i_hoplimit])))




        if not isdup:
            self.client.publish("json/nodup", json.dumps(msgjsonplus))

        self.client.publish("json/all", json.dumps(msgjsonplus))
        

        













    def decode_encrypted(self, mp, key):
            
            try:
                # Convert key to bytes
                key_bytes = base64.b64decode(key.encode('ascii'))
        
                nonce_packet_id = getattr(mp, "id").to_bytes(8, "little")
                nonce_from_node = getattr(mp, "from").to_bytes(8, "little")

                # Put both parts into a single byte array.
                nonce = nonce_packet_id + nonce_from_node

                cipher = Cipher(algorithms.AES(key_bytes), modes.CTR(nonce), backend=default_backend())
                decryptor = cipher.decryptor()
                decrypted_bytes = decryptor.update(getattr(mp, "encrypted")) + decryptor.finalize()

                data = mesh_pb2.Data()
                data.ParseFromString(decrypted_bytes)
                mp.decoded.CopyFrom(data)

            except Exception as e:

                # logging.debug(f"failed to decrypt: \n{mp}")
                logging.debug(f"*** Decryption failed: {str(e)}")
                return



    def decode_payload(self, mp):
        pl = None
        match mp.decoded.portnum:

            case portnums_pb2.NODEINFO_APP:
                pl = mesh_pb2.User()

            case portnums_pb2.POSITION_APP:
                pl = mesh_pb2.Position()

            case portnums_pb2.NEIGHBORINFO_APP:
                pl = mesh_pb2.NeighborInfo()

            case portnums_pb2.TELEMETRY_APP:
                pl = telemetry_pb2.Telemetry()

            case portnums_pb2.TRACEROUTE_APP:
                pl = mesh_pb2.RouteDiscovery()

            case portnums_pb2.ROUTING_APP:
                pl = mesh_pb2.Routing()

            case portnums_pb2.TRACEROUTE_APP:
                pl = mesh_pb2.RouteDiscovery()

            case portnums_pb2.STORE_FORWARD_APP:
                pl = storeforward_pb2.StoreAndForward()

            case portnums_pb2.ADMIN_APP:
                pl = admin_pb2.AdminMessage()

            case portnums_pb2.REMOTE_HARDWARE_APP:
                pl = remote_hardware_pb2.HardwareMessage()

            case portnums_pb2.SIMULATOR_APP:
                pl = mesh_pb2.Compressed()
            
            case portnums_pb2.WAYPOINT_APP:
                pl = mesh_pb2.Waypoint()

            case portnums_pb2.PAXCOUNTER_APP:
                pl = paxcount_pb2.Paxcount()

            case portnums_pb2.STORE_FORWARD_APP:
                pl = storeforward_pb2.StoreAndForward()
            
            case portnums_pb2.NEIGHBORINFO_APP: 
                pl = mesh_pb2.NeighborInfo()

            case portnums_pb2.MAP_REPORT_APP:
                pl = mqtt_pb2.MapReport()

            case portnums_pb2.POWERSTRESS_APP:
                pl = powermon_pb2.PowerStressMessage()

            # portnums_pb2.TEXT_MESSAGE_APP: text
            # portnums_pb2.RANGE_TEST_APP: text
            # portnums_pb2.DETECTION_SENSOR_APP: text

            case _:
                logging.info(f"*** Packet type not found: {mp.decoded.portnum}")

        try:
            pl.ParseFromString(mp.decoded.payload)
        except Exception as e:
            logging.info(f"*** {portnums_pb2.PortNum.Name(mp.decoded.portnum)}: {str(e)}")

        return(pl)


    def dec2hex(self, code):
        return('!' + hex(code)[2:].zfill(8))
    
    def base642hex(self, code):
        return(hex(int.from_bytes(base64.b64decode(code), "big"))[2:].zfill(12))

    def duplicated(self, key):
        dt = datetime.now()
        dup = self.dup

        # clean old data
        for k in list(dup.keys()):
            if (dt - dup[k]).total_seconds() > 60:
                del dup[k]

        if not dup.get(key):
            dup[key] = dt
            return(False)

        return(True)
        


if __name__ == "__main__":

    config = {}
    config["MqttServer"] = os.environ.get("MQTT_SERVER")
    config["MqttPort"] = os.environ.get("MQTT_PORT")
    config["MqttUser"] = os.environ.get("MQTT_USER")
    config["MqttPassword"] = os.environ.get("MQTT_PASSWORD")
    config["MqttTopic"] = os.environ.get("MQTT_TOPIC")

    cli = MeshtasticMQTT(config)
    cli.start()



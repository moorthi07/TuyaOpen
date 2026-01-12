import paho.mqtt.client as mqtt

# Call Client() only once, with keyword args
client = mqtt.Client(client_id="test-client")  # don't pass callback_api_version for simplicity

# Callbacks
def on_connect(client, userdata, flags, rc):
    print("Connected with result code:", rc)
    # Subscribe to your topic
    client.subscribe("tuya/tos-test")

def on_message(client, userdata, msg):
    print(msg.topic, str(msg.payload))

# Set callbacks
client.on_connect = on_connect
client.on_message = on_message

# Username/password
client.username_pw_set("Botler", "Botler")

# TLS configuration
client.tls_set("./emqxsl-ca.crt")  # path to your EMQX CA file

# Connect and start loop
client.connect("c22d3035.ala.us-east-1.emqxsl.com", 8883, 60)
client.loop_forever()

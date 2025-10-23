import uuid
import json
from confluent_kafka import Producer

producer_config = {
    'bootstrap.servers': 'localhost:9092'
}

producer = Producer(producer_config)

# simple producer event.
order = {
    'order_id': str(uuid.uuid4()),
    'user': 'Abhijeet',
    'item': 'Pizza',
    'quantity': 2
}



# let's convert the order json data into bytes that kafka understand.
byte_data = json.dumps(order).encode("utf-8")
print(f"Serialized data: {byte_data}")

# simple creating a simple function for log our kafka logs.
def delivery_report(err, msg):
    if err is not None:
        print(f'Error: {err}')
    else:
        # FIX: Use double quotes for the inner string
        print(f"Message delivered: {msg.value().decode('utf-8')}")
        print(f"Topic: {msg.topic()}, Partition: {msg.partition()}, Offset: {msg.offset()}")

# now send this byte data to kafka service :
try:
    producer.produce(
        topic='orders',
        value=byte_data,
        callback=delivery_report
    )

    # Trigger delivery report callbacks
    producer.poll(0)

    # Wait for any outstanding messages to be delivered
    producer.flush()

    print("Message sent successfully!")

except Exception as e:
    print(f"Failed to send message: {e}")


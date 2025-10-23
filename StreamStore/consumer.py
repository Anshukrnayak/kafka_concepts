import json

from confluent_kafka import Consumer

consumer_config={
    'bootstrap.servers': 'localhost:9092',
    'group.id':'order_tracker',
    'auto.offset.reset':'earliest'
}

consumer=Consumer(
    consumer_config
)

# let's subscribe this consumer with producer :

consumer.subscribe(['orders'])
print('Listening for events : ')

while True:
    message=consumer.poll(1.0)

    if message is None:
        continue
    if message.error():
        print(f'we got errors : {message.error()} ')
        continue
    value=message.value().decode('utf-8')
    order=json.loads(value)

    print(order)
    break






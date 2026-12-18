import json, random, time, uuid
from datetime import datetime, timedelta, timezone
from confluent_kafka import Producer

p = Producer({"bootstrap.servers": "localhost:19092"})
cards = [f"card_{i}" for i in range(50)]
merchants = [f"m_{i}" for i in range(10)]

def now(minutes_back=0):
    t = datetime.now(timezone.utc) - timedelta(minutes=minutes_back)
    return t.strftime("%Y-%m-%dT%H:%M:%S")

def make_event(card=None, amount=None, minutes_back=0):
    return {
        "transaction_id": str(uuid.uuid4()),
        "card_id": card or random.choice(cards),
        "merchant_id": random.choice(merchants),
        "amount": amount if amount is not None else round(random.uniform(50, 3000), 2),
        "event_time": now(minutes_back),
    }

def send(e):
    p.produce("payments", json.dumps(e).encode())
    p.poll(0)

while True:
    r = random.random()
    if r < 0.03:
        e = make_event()
        if random.random() < 0.5:
            e["amount"] = -100
        else:
            del e["transaction_id"]
        send(e); print("BAD", e)
    elif r < 0.08:
        e = make_event(); send(e); send(e); print("DUPLICATE")
    elif r < 0.13:
        send(make_event(minutes_back=random.randint(1, 8))); print("LATE")
    elif r < 0.16:
        c = random.choice(cards)
        for _ in range(8):
            send(make_event(card=c, amount=random.uniform(500, 2000)))
            time.sleep(0.2)
        print("FRAUD BURST", c)
    else:
        e = make_event()
        if random.random() < 0.05:
            e["device_os"] = "android"
        send(e)
    time.sleep(0.3)

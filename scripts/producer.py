import argparse
import heapq
import random
import time
from datetime import datetime, timedelta, timezone
from itertools import count

from confluent_kafka import Producer

from event_data import DATA_DIR, encode, load_menu, load_stores, timestamp


ORDER_TOPIC = "qsr.orders"
PAYMENT_TOPIC = "qsr.payments"
CHANNELS = ("DINE_IN", "TAKEAWAY", "DELIVERY", "DRIVE_THRU")
PAYMENT_METHODS = ("UPI", "CARD", "CASH", "WALLET")


def build_order(order_id, store_id, menu, order_time):
    selected = random.sample(menu, k=random.randint(1, min(3, len(menu))))
    items = [
        {"item_id": item_id, "qty": qty, "unit_price": price}
        for item_id, price in selected
        for qty in [random.randint(1, 3)]
    ]
    total = round(sum(item["qty"] * item["unit_price"] for item in items), 2)
    method = random.choice(PAYMENT_METHODS)
    return {
        "order_id": order_id,
        "store_id": store_id,
        "channel": random.choice(CHANNELS),
        "payment_method": method,
        "order_ts": timestamp(order_time),
        "currency": "INR",
        "order_total": total,
        "items": items,
    }


def build_payment(order, payment_time):
    return {
        "payment_id": f"PAY-{random.randbytes(3).hex()}",
        "order_id": order["order_id"],
        "payment_ts": timestamp(payment_time),
        "status": "SUCCESS",
        "amount": order["order_total"],
        "method": order["payment_method"],
    }


def delivery_report(error, message):
    if error:
        print(f"Kafka delivery failed for {message.topic()}: {error}")


def publish(producer, topic, key, value):
    producer.produce(topic, key=key.encode("utf-8"), value=value, on_delivery=delivery_report)
    producer.poll(0)


def main():
    parser = argparse.ArgumentParser(description="Continuously publish QSR order and payment events.")
    parser.add_argument("--rate", type=float, default=2)
    parser.add_argument("--late-pct", type=float, default=0)
    parser.add_argument("--very-late-pct", type=float, default=0)
    parser.add_argument("--dup-pct", type=float, default=0)
    parser.add_argument("--burst", action="store_true")
    parser.add_argument("--unpaid-pct", type=float, default=0)
    parser.add_argument("--payment-delay-max", type=int, default=120)
    parser.add_argument("--stores-file", default=DATA_DIR / "stores.csv")
    parser.add_argument("--menu-file", default=DATA_DIR / "menu_items.csv")
    args = parser.parse_args()

    percentages = (args.late_pct, args.very_late_pct, args.dup_pct, args.unpaid_pct)
    if args.rate <= 0 or any(not 0 <= value <= 100 for value in percentages):
        parser.error("--rate must be positive and percentages must be between 0 and 100")
    if args.late_pct + args.very_late_pct > 100:
        parser.error("--late-pct and --very-late-pct cannot total more than 100")
    if args.payment_delay_max < 5:
        parser.error("--payment-delay-max must be at least 5 seconds")

    stores, menu = load_stores(args.stores_file), load_menu(args.menu_file)
    producer = Producer({"bootstrap.servers": "localhost:9092"})
    delayed, sequence = [], count()
    order_number = count(1)
    next_order = time.monotonic()
    next_burst = time.monotonic() + 180

    print("Simulator started. Press Ctrl+C to stop.")
    try:
        while True:
            now = time.monotonic()
            while args.burst and now >= next_burst + 20:
                next_burst += 180
            burst_active = args.burst and next_burst <= now < next_burst + 20

            while delayed and delayed[0][0] <= now:
                _, _, topic, key, value = heapq.heappop(delayed)
                publish(producer, topic, key, value)

            if now >= next_order:
                arrival_time = datetime.now(timezone.utc)
                roll = random.random() * 100
                if roll < args.very_late_pct:
                    order_time = arrival_time - timedelta(minutes=random.uniform(10, 30))
                elif roll < args.very_late_pct + args.late_pct:
                    order_time = arrival_time - timedelta(seconds=random.uniform(20, 90))
                else:
                    order_time = arrival_time

                order_id = f"ORD-{arrival_time:%Y%m%d}-{next(order_number):06d}"
                order = build_order(order_id, random.choice(stores), menu, order_time)
                order_value = encode(order)
                publish(producer, ORDER_TOPIC, order_id, order_value)

                if random.random() * 100 < args.dup_pct:
                    heapq.heappush(delayed, (now + random.uniform(2, 5), next(sequence), ORDER_TOPIC, order_id, order_value))

                if random.random() * 100 >= args.unpaid_pct:
                    delay = random.uniform(5, args.payment_delay_max)
                    payment = build_payment(order, order_time + timedelta(seconds=delay))
                    heapq.heappush(delayed, (now + delay, next(sequence), PAYMENT_TOPIC, order_id, encode(payment)))

                next_order = now + 1 / (args.rate * (10 if burst_active else 1))

            wake_at = min(
                next_order,
                delayed[0][0] if delayed else float("inf"),
                next_burst if args.burst and not burst_active else next_burst + 20 if args.burst else float("inf"),
            )
            time.sleep(min(0.5, max(0, wake_at - time.monotonic())))

    except KeyboardInterrupt:
        print("Stopping simulator...")
    finally:
        remaining = producer.flush(10)
        if remaining:
            print(f"Warning: {remaining} Kafka messages were not delivered.")


if __name__ == "__main__":
    main()

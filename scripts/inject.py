import argparse
import random
from datetime import datetime, timezone

from confluent_kafka import Producer

from event_data import DATA_DIR, encode, load_menu, load_stores, parse_offset, timestamp


def main():
    parser = argparse.ArgumentParser(description="Publish one order with a controlled event time.")
    parser.add_argument("--order-id", required=True)
    parser.add_argument("--store", required=True)
    parser.add_argument("--ts-offset", required=True, help="For example: -45s or -25m")
    parser.add_argument("--stores-file", default=DATA_DIR / "stores.csv")
    parser.add_argument("--menu-file", default=DATA_DIR / "menu_items.csv")
    args = parser.parse_args()

    stores, menu = load_stores(args.stores_file), load_menu(args.menu_file)
    if args.store not in stores:
        parser.error(f"Unknown store {args.store}; it must exist in {args.stores_file}")

    item_id, price = random.choice(menu)
    event_time = datetime.now(timezone.utc) + parse_offset(args.ts_offset)
    order = {
        "order_id": args.order_id,
        "store_id": args.store,
        "channel": "DELIVERY",
        "payment_method": "UPI",
        "order_ts": timestamp(event_time),
        "currency": "INR",
        "order_total": price,
        "items": [{"item_id": item_id, "qty": 1, "unit_price": price}],
    }

    delivery_errors = []

    def report_delivery(error, _message):
        if error:
            delivery_errors.append(error)

    producer = Producer({"bootstrap.servers": "localhost:9092"})
    producer.produce(
        "qsr.orders",
        key=args.order_id.encode("utf-8"),
        value=encode(order),
        on_delivery=report_delivery,
    )
    undelivered = producer.flush(10)
    if undelivered or delivery_errors:
        raise RuntimeError(f"Kafka did not accept the injected order: {delivery_errors[0] if delivery_errors else 'timed out'}")
    print(f"Injected {args.order_id} with order_ts={order['order_ts']}")


if __name__ == "__main__":
    main()

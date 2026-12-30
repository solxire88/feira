"""A few made-up orders in the shape of the Olist CSVs."""
import csv

ORDERS = [
    # id, customer, status, purchased, approved, shipped, delivered, estimated
    ("o1", "c1", "delivered", "2017-11-24 10:00:00", "2017-11-24 11:00:00",
     "2017-11-25 09:00:00", "2017-11-28 15:00:00", "2017-12-10 00:00:00"),
    ("o2", "c2", "canceled", "2017-11-24 12:00:00", "2017-11-24 13:00:00",
     "", "", "2017-12-11 00:00:00"),
    # shipped before it was approved, and no items
    ("o3", "c1", "shipped", "2017-11-25 08:00:00", "2017-11-27 08:00:00",
     "2017-11-26 08:00:00", "", "2017-12-12 00:00:00"),
    ("o4", "c2", "invoiced", "2017-12-02 23:30:00", "2017-12-03 00:10:00",
     "", "", "2017-12-20 00:00:00"),
]
ITEMS = [("o1", "1", "100.00", "8.90"), ("o1", "2", "40.00", "10.00"),
         ("o2", "1", "19.99", "5.01"), ("o4", "1", "50.00", "0.00")]
CUSTOMERS = [("c1", "SP"), ("c2", "RJ")]


def write_csvs(folder):
    def write(name, header, rows):
        with open(folder / name, "w", newline="") as file:
            writer = csv.writer(file)
            writer.writerow(header)
            writer.writerows(rows)

    write("olist_orders_dataset.csv",
          ["order_id", "customer_id", "order_status", "order_purchase_timestamp",
           "order_approved_at", "order_delivered_carrier_date",
           "order_delivered_customer_date", "order_estimated_delivery_date"], ORDERS)
    write("olist_order_items_dataset.csv",
          ["order_id", "order_item_id", "price", "freight_value"], ITEMS)
    write("olist_customers_dataset.csv", ["customer_id", "customer_state"], CUSTOMERS)
    return folder

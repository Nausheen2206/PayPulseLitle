import happybase


HOST = "localhost"
PORT = 9090
TABLES = {
    "transactions": {
        "d": {},
        "b": {},
        "s": {},
        "r": {},
    },
    "customer_behavior": {
        "h": {},
        "t": {},
    },
    "rail_metrics": {
        "m": {},
    },
}


def main():
    connection = happybase.Connection(HOST, port=PORT, timeout=5000)
    try:
        connection.open()
        existing = set(connection.tables())
        for name, families in TABLES.items():
            encoded_name = name.encode("ascii")
            if encoded_name not in existing:
                connection.create_table(name, families)
                print(f"Created HBase table: {name}")
            else:
                print(f"HBase table already exists: {name}")
    finally:
        connection.close()


if __name__ == "__main__":
    main()

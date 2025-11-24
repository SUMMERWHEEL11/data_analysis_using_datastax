from cassandra.cluster import Cluster
from cassandra.auth import PlainTextAuthProvider
import csv
import sys
import time


ASTRA_SECURE_BUNDLE = "secure-connect-bhaskar-adhikary-assignment-8.zip"
ASTRA_TOKEN = "AstraCS:lvqxyskcBfxAUgyxaGgcezTo:8a526288302b1d8afee3ab24cdb2aefa73bf867d08788ad9c2b424a85720fab6"
KEYSPACE = "assignment_8"
CSV_PATH = "customers.csv"
BATCH_SIZE = 200         
PROGRESS_EVERY = 100     


def open_session():
    auth = PlainTextAuthProvider("token", ASTRA_TOKEN)
    cluster = Cluster(cloud={'secure_connect_bundle': ASTRA_SECURE_BUNDLE}, auth_provider=auth)
    session = cluster.connect(KEYSPACE)
    return session, cluster

def safe_int(x):
    try:
        if x is None:
            return None
        s = str(x).strip().replace(",", "")
        if s == "":
            return None
        return int(float(s))
    except:
        return None

def flush_futures(futures):
    """Wait for all ResponseFuture objects in the list and return (succeeded, failed)."""
    succ = 0
    fail = 0
    for fut in futures:
        try:
            fut.result()   # will raise if insert errored
            succ += 1
        except Exception as e:
            fail += 1
            # print a condensed error for debugging — don't flood the terminal
            print("  Insert error (async):", repr(e))
    return succ, fail

def main():
    # check CSV avail
    try:
        open(CSV_PATH, "r", encoding="utf-8").close()
    except Exception as e:
        print("Cannot open CSV:", e); sys.exit(1)

    # print header/sample
    with open(CSV_PATH, "r", encoding="utf-8", errors="replace") as fh:
        reader = csv.reader(fh)
        header = next(reader, None)
        sample = next(reader, None)
    print("Detected CSV header:", header)
    print("Sample row:", sample)

    session, cluster = open_session()
    insert_q = session.prepare("""
        INSERT INTO customer (customer_id, gender, age, number_of_kids)
        VALUES (?, ?, ?, ?)
    """)

    start = time.time()
    inserted = 0
    skipped = 0
    in_flight = []   # list of ResponseFuture

    with open(CSV_PATH, "r", encoding="utf-8", errors="replace") as fh:
        reader = csv.DictReader(fh)
        for rnum, row in enumerate(reader, start=2):
            id_raw = row.get("id") or row.get("customer_id") or row.get("cust_id")
            gender = row.get("gender") or None
            age_raw = row.get("age") or None
            kids_raw = row.get("number_of_kids") or row.get("num_kids") or None

            cust_id = safe_int(id_raw)
            age = safe_int(age_raw)
            kids = safe_int(kids_raw)

            if cust_id is None:
                skipped += 1
                if (rnum % PROGRESS_EVERY) == 0:
                    print(f"[{rnum}] skipping invalid id; inserted so far: {inserted}")
                continue

            try:
                fut = session.execute_async(insert_q, (cust_id, gender, age, kids))
                in_flight.append(fut)
            except Exception as e:
                # synchronous insertion error
                skipped += 1
                print(f"Immediate execute error at row {rnum}: {e}")

            # when we reach BATCH_SIZE futures, wait for them to complete
            if len(in_flight) >= BATCH_SIZE:
                succ, fail = flush_futures(in_flight)
                inserted += succ
                skipped += fail
                in_flight = []

            if (rnum % PROGRESS_EVERY) == 0:
                print(f"[{rnum}] processed. Inserted so far: {inserted}, Skipped: {skipped}")

    # flush any remaining futures
    if in_flight:
        succ, fail = flush_futures(in_flight)
        inserted += succ
        skipped += fail

    elapsed = time.time() - start
    print(f"Finished. Inserted: {inserted}, Skipped: {skipped}, Time: {elapsed:.1f}s")
    cluster.shutdown()

if __name__ == "__main__":
    main()

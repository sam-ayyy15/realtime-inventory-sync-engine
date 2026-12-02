from spark.utils import compute_net_deltas


def _event(idempotency_key, warehouse_id="WH-001", product_id="SKU-1", delta=100):
    return {
        "idempotency_key": idempotency_key,
        "warehouse_id": warehouse_id,
        "product_id": product_id,
        "delta_quantity": delta,
    }


def test_single_new_event_counted_once():
    rows = [_event("k1", delta=100)]
    deltas = compute_net_deltas(rows, inserted_keys={"k1"})
    assert deltas == {("WH-001", "SKU-1"): 100}


def test_two_copies_of_same_event_in_one_batch_counted_once():
    rows = [_event("k1", delta=500), _event("k1", delta=500)]
    deltas = compute_net_deltas(rows, inserted_keys={"k1"})
    assert deltas == {("WH-001", "SKU-1"): 500}


def test_redelivered_event_from_prior_batch_excluded():
    rows = [_event("already-committed", delta=999)]
    deltas = compute_net_deltas(rows, inserted_keys=set())
    assert deltas == {}


def test_multiple_distinct_events_same_warehouse_product_sum_correctly():
    rows = [_event("k1", delta=100), _event("k2", delta=-30)]
    deltas = compute_net_deltas(rows, inserted_keys={"k1", "k2"})
    assert deltas == {("WH-001", "SKU-1"): 70}


def test_distinct_warehouse_product_pairs_kept_separate():
    rows = [
        _event("k1", warehouse_id="WH-001", product_id="SKU-1", delta=10),
        _event("k2", warehouse_id="WH-002", product_id="SKU-1", delta=20),
    ]
    deltas = compute_net_deltas(rows, inserted_keys={"k1", "k2"})
    assert deltas == {("WH-001", "SKU-1"): 10, ("WH-002", "SKU-1"): 20}

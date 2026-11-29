from router.policies import RoundRobin, rendezvous

EDGES = ["edge-a", "edge-b", "edge-c"]


def test_rendezvous_is_deterministic_and_complete():
    assert rendezvous("k", EDGES) == rendezvous("k", list(reversed(EDGES)))
    assert sorted(rendezvous("k", EDGES)) == EDGES


def test_rendezvous_removing_an_edge_only_moves_its_keys():
    keys = [f"obj-{i}" for i in range(200)]
    before = {k: rendezvous(k, EDGES)[0] for k in keys}
    after = {k: rendezvous(k, ["edge-a", "edge-b"])[0] for k in keys}
    for k in keys:
        if before[k] != "edge-c":
            assert after[k] == before[k]


def test_round_robin_rotates():
    rr = RoundRobin()
    firsts = [rr.order("k", EDGES)[0] for _ in range(6)]
    assert firsts == EDGES * 2
    assert rr.order("k", []) == []

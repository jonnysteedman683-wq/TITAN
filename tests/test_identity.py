from titan.identity import unique_consumer_id


def test_unique_consumer_ids_include_role_and_are_unique() -> None:
    first = unique_consumer_id("worker", "code")
    second = unique_consumer_id("worker", "code")

    assert first.startswith("worker-code-")
    assert second.startswith("worker-code-")
    assert first != second

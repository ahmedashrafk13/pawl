import pytest
from pydantic import ValidationError

from pawl import PayloadTooLarge, step
from pawl.serde import dumps, loads


def test_tool_schema_comes_from_the_signature():
    @step("t.refund", effect="idempotent")
    def refund(ctx, order_id: str, amount_cents: int, note: str = ""):
        """Refund an order."""

    schema = refund.tool_schema()
    assert schema["description"] == "Refund an order."
    assert schema["input_schema"]["required"] == ["order_id", "amount_cents"]
    assert schema["input_schema"]["additionalProperties"] is False
    assert refund.validate({"order_id": "A", "amount_cents": 5}) == {"order_id": "A", "amount_cents": 5, "note": ""}
    with pytest.raises(ValidationError):
        refund.validate({"order_id": "A", "amount_cents": 5, "admin": True})


def test_effect_must_be_declared():
    with pytest.raises(TypeError):
        step("t.nope")  # type: ignore[call-arg]


@pytest.mark.parametrize(
    "bad",
    [
        lambda: step("t.x", effect="none")(lambda order: 1),
        lambda: step("t.x", effect="none", reconcile=print)(lambda ctx: 1),
    ],
)
def test_misuse_is_caught_at_import_time(bad):
    with pytest.raises(TypeError):
        bad()


def test_async_transactional_is_refused():
    with pytest.raises(TypeError, match="plain function"):

        @step("t.y", effect="transactional")
        async def y(ctx): ...


def test_serde_keeps_what_javascript_would_lose():
    for value in (2**63, "\x00", "\ud800", 1.0, {"b": 1, "a": 2}):
        assert loads(dumps(value)) == value
    with pytest.raises(ValueError):
        dumps(float("nan"))
    with pytest.raises(PayloadTooLarge):
        dumps("x" * 2_000_000)

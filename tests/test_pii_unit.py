"""PII masking edge cases: mask phones and emails, leave timestamps, IDs and numbers alone."""

import pytest

from gateway.filters.pii import mask_text


@pytest.mark.parametrize("raw", [
    "+1-555-0100", "(555) 010-0199", "555.010.0142", "+44 20 7946 0958", "555-0100", "+31 6 1234 5678",
])
def test_phones_masked(raw):
    assert mask_text(f"call {raw} today") == "call [PHONE] today"


def test_emails_masked():
    assert mask_text("mail a.b+c@mail.example.co.uk now") == "mail [EMAIL] now"


@pytest.mark.parametrize("raw", [
    "2026-12-11T16:13:00.123456+00:00", "2026-12-11", "93.184.215.14", "3f2a1b4c-4521-8834-9abc-123456789012",
    "order 1234567", "v1.2.3", "price 12.50 - 13.75", "seq 1048576",
])
def test_non_pii_untouched(raw):
    assert mask_text(raw) == raw

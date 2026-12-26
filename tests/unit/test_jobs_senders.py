"""How a reminder leaves: on whose channel, with what outcome, and what a log line may carry."""

from __future__ import annotations

import asyncio
import logging
import sys
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import httpx
import pytest

from cogno_sync.jobs import reminders as rem
from cogno_sync.jobs import senders
from cogno_sync.jobs.reminders import Reminder, WallClock
from cogno_sync.jobs.senders import (ChannelReminderSender, EmailReminderSender, LoggingReminderSender,
                                     ReminderSender, RoutingReminderSender, SendOutcome)

NOON = datetime(2031, 5, 6, 12, 0)
SECRET = "https://example.com/bot-TOKEN/send"


def row(recipient: str = "ana-id", tenant: str = "acme", **over) -> Reminder:
    return Reminder(reminder_id="r1", tenant_id=tenant, due_at=NOON, recipient=recipient,
                    summary="see you at six", **over)


class Channel:
    def __init__(self, name: str = "wa", answer=None) -> None:
        self.name = name
        self.answer = answer or SimpleNamespace(ok=True, error="")
        self.got: "list[tuple[str, object]]" = []

    async def send(self, recipient, message):
        self.got.append((recipient, message))
        if isinstance(self.answer, BaseException):
            raise self.answer
        return self.answer


def as_message(text: str) -> dict:
    return {"text": text}


# ── reading a failure ────────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("text, cls", [
    ("403 Forbidden", "channel_4xx"), ("  500", "channel_5xx"),
    (f"Client error '401 Unauthorized' for url '{SECRET}'", "channel_4xx"),
    (f"Server error '503 Service Unavailable' for url '{SECRET}'", "channel_5xx"),
    ("ReadTimeout", "transport"), (" ConnectError ", "transport"),
    ("chat 4001234 not found", "other"), ("4001 things", "other"), ("302 Found", "other"),
    ("connection refused", "other"), ("", "other"), (None, "other"),
])
def test_a_class_is_read_off_the_text_and_never_guessed(text, cls):
    assert senders.classify_channel_error(text) == cls


@pytest.mark.parametrize("exc, cls", [
    (TimeoutError(), "transport"), (asyncio.TimeoutError(), "transport"), (ConnectionResetError(), "transport"),
    (httpx.ReadTimeout("x"), "transport"), (httpx.InvalidURL("x"), "other"), (KeyError("x"), "other"),
], ids=lambda v: v if isinstance(v, str) else type(v).__name__)
def test_the_class_of_an_exception(exc, cls):
    assert senders.classify_send_exception(exc) == cls


def test_without_httpx_nothing_breaks(monkeypatch):
    monkeypatch.setitem(sys.modules, "httpx", None)
    senders._transport_class_names.cache_clear()
    try:
        assert senders.classify_channel_error("ReadTimeout") == "other"
        assert senders.classify_send_exception(KeyError()) == "other"
        assert senders.classify_send_exception(TimeoutError()) == "transport"
    finally:
        senders._transport_class_names.cache_clear()


def test_a_value_is_shown_only_through_the_digest():
    assert senders.shown(None, "ana-id") == "-"
    assert senders.shown(lambda v: v[::-1], "ana-id") == "di-ana"
    assert senders.shown(lambda v: 1 / 0, "ana-id") == "-"
    assert senders.shown(len, None) == "0"


def test_a_rehearsal_is_read_as_no_delivery_and_a_delivery_as_only_that():
    rehearsal = senders.outcome_of(SendOutcome(True, self_settled=True, rehearsed=True))
    assert (rehearsal.ok, rehearsal.self_settled, rehearsal.rehearsed) == (False, True, True)
    assert senders.outcome_of(SimpleNamespace(ok=1, error="transport", reason="busy")) == SendOutcome(True)


# ── one channel ──────────────────────────────────────────────────────────────────────────

async def test_one_channel_sends_the_built_message_and_tells_what_was_said():
    said = []

    async def said_outside(**kw):
        said.append(kw)
    channel = Channel()
    sender = ChannelReminderSender(channel, message=as_message, said_outside=said_outside)
    assert isinstance(sender, ReminderSender)
    assert await sender.send(row()) is True
    assert channel.got == [("ana-id", {"text": "see you at six"})]
    assert said == [{"tenant_id": "acme", "user_id": "ana-id", "provider": "wa"}]


async def test_a_refusal_is_a_class_and_nobody_is_told(caplog):
    said = []
    channel = Channel(answer=SimpleNamespace(ok=False, error=f"Client error '401 X' for url '{SECRET}'"))
    sender = ChannelReminderSender(channel, message=as_message, said_outside=lambda **kw: said.append(kw))
    assert await sender.send_outcome(row()) == SendOutcome(False, "channel_4xx")
    assert await sender.send_outcome(row(recipient="")) == SendOutcome(False, "no_recipient")
    assert len(channel.got) == 1 and said == [] and "TOKEN" not in caplog.text


async def test_an_answer_that_says_nothing_is_not_a_delivery(caplog):
    for answer in (None, SimpleNamespace(), object()):
        channel = Channel()
        channel.answer = answer
        assert await ChannelReminderSender(channel, message=as_message).send_outcome(row()) == \
            SendOutcome(False, "other")
    assert await ChannelReminderSender(Channel(), message=as_message).send(row()) is True
    assert not caplog.records, "with nobody to tell, nothing failed"


@pytest.mark.parametrize("trouble", ["raises", "hangs", "cancels itself"])
async def test_what_happens_after_the_message_left_never_turns_it_into_a_failure(trouble, caplog):
    async def said_outside(**kw):
        if trouble == "raises":
            raise RuntimeError("ana-id is unknown")
        if trouble == "cancels itself":
            raise asyncio.CancelledError()
        await asyncio.Event().wait()
    sender = ChannelReminderSender(Channel(), message=as_message, said_outside=said_outside, note_timeout_s=0.01)
    assert await asyncio.wait_for(sender.send_outcome(row()), 2) == SendOutcome(True)
    assert "event=reminder_said_outside_failed" in caplog.text and "ana-id" not in caplog.text


# ── the channel each person is on ────────────────────────────────────────────────────────

class Registry:
    """Two channels for acme, one for globex, and a record of what it was asked."""

    def __init__(self, **over) -> None:
        self.asked: "list[tuple]" = []
        self.rows = {("acme", "wa"): self._reg("acme", "wa"), ("acme", "tg"): self._reg("acme", "tg"),
                     ("globex", "wa"): self._reg("globex", "wa"), **over}

    @staticmethod
    def _reg(tenant, provider):
        return SimpleNamespace(tenant_id=tenant, provider=provider, channel=Channel(f"{provider}-adapter"))

    def for_provider(self, tenant_id, provider):
        self.asked.append((tenant_id, provider))
        return self.rows.get((tenant_id, provider))

    def for_tenant(self, tenant_id):
        self.asked.append((tenant_id,))
        return next((r for (t, _), r in self.rows.items() if t == tenant_id), None)

    def got(self):
        return {f"{t}/{p}": r.channel.got for (t, p), r in self.rows.items() if r.channel.got}


class People:
    def __init__(self, **provider_of) -> None:
        self.provider_of = provider_of

    async def get(self, tenant_id, recipient):
        found = self.provider_of.get(recipient.replace("-", "_"))
        if isinstance(found, Exception):
            raise found
        return found if found is None or not isinstance(found, str) else SimpleNamespace(extra={"provider": found})


async def test_each_person_is_written_to_on_their_own_channel_of_the_rows_tenant():
    said = []

    async def said_outside(**kw):
        said.append(kw["provider"])
    reg = Registry()
    sender = RoutingReminderSender(reg, People(ana_id="tg"), message=as_message, said_outside=said_outside)
    assert await sender.send(row()) is True
    assert list(reg.got()) == ["acme/tg"] and reg.asked == [("acme", "tg")] and said == ["tg"]
    assert await sender.send_outcome(row(tenant="globex")) == SendOutcome(False, "no_channel"), \
        "globex has no such channel, and is not lent the one of acme"
    assert list(reg.got()) == ["acme/tg"]


@pytest.mark.parametrize("person, error", [
    (None, "no_channel"), (SimpleNamespace(extra=None), "no_channel"), (SimpleNamespace(extra={}), "no_channel"),
    (RuntimeError("ana-id"), "other"), ("signal", "no_channel"),
], ids=["unknown", "no-extra", "no-provider", "unreadable", "no-such-channel"])
async def test_when_nothing_says_which_channel_nothing_is_sent(person, error, caplog):
    reg = Registry()
    sender = RoutingReminderSender(reg, People(ana_id=person), message=as_message)
    assert await sender.send_outcome(row()) == SendOutcome(False, error)
    assert reg.got() == {} and "event=reminder_no_channel tenant=acme id=r1" in caplog.text
    assert ("event=reminder_channel_unavailable" in caplog.text) is (person == "signal")
    assert "ana-id" not in caplog.text


@pytest.mark.parametrize("person", [None, RuntimeError("x")], ids=["unknown", "unreadable"])
async def test_the_first_channel_is_used_only_when_asked_for_by_name(person, caplog):
    reg = Registry()
    assert await RoutingReminderSender(reg, message=as_message, first_channel_fallback=True).send(row()) is True
    assert not caplog.records, "with no directory there is nothing to fail"
    reg = Registry()
    sender = RoutingReminderSender(reg, People(ana_id=person), message=as_message, first_channel_fallback=True)
    assert await sender.send(row()) is True and list(reg.got()) == ["acme/wa"]
    assert (await RoutingReminderSender(reg, message=as_message, first_channel_fallback=True)
            .send_outcome(row(tenant="initech"))).error == "no_channel"
    for not_true in (1, "true"):
        with pytest.raises(ValueError, match="no directory"):
            RoutingReminderSender(reg, message=as_message, first_channel_fallback=not_true)


@pytest.mark.parametrize("fallback", [False, True])
async def test_a_channel_of_another_tenant_is_refused(fallback, caplog):
    """The registry is somebody's code too: one that guesses must not send acme's text through globex."""
    wrong = Registry()
    wrong.rows[("acme", "wa")] = wrong.rows[("globex", "wa")]
    sender = RoutingReminderSender(wrong, None if fallback else People(ana_id="wa"), message=as_message,
                                   first_channel_fallback=fallback)
    assert await sender.send_outcome(row()) == SendOutcome(False, "no_channel")
    assert wrong.got() == {}
    refused = [r for r in caplog.records if "event=reminder_channel_refused" in r.message]
    assert [r.levelno for r in refused] == [logging.ERROR]


async def test_a_registry_that_does_not_know_providers_or_tenants_still_works():
    channel = Channel("only")

    class Small:
        def for_tenant(self, tenant_id):
            return SimpleNamespace(channel=channel)
    sender = RoutingReminderSender(Small(), People(ana_id="wa"), message=as_message, first_channel_fallback=True)
    assert await sender.send(row()) is True and len(channel.got) == 1


async def test_no_recipient_is_said():
    sender = RoutingReminderSender(Registry(), People(), message=as_message)
    assert await sender.send_outcome(row(recipient="")) == SendOutcome(False, "no_recipient")


async def test_reach_chooses_the_attempts_only_for_what_a_person_asked_for():
    reg, asked = Registry(), []
    reg.rows[("acme", "wa")].channel.answer = ConnectionError(SECRET)

    async def reach(reminder, attempt):
        asked.append(reminder.kind)
        report = []
        first = await attempt("ana-on-wa", report)
        assert first == SendOutcome(False, "transport") and isinstance(report[0], ConnectionError)
        reminder.doubt_channel = "wa"
        second = await attempt(None, report)
        assert getattr(report[1], "ok") is True
        return second
    sender = RoutingReminderSender(reg, People(ana_on_wa="wa", ana_id="tg"), message=as_message, reach=reach)
    asked_for, booked = row(), row(start_at=NOON)
    assert await sender.send_outcome(asked_for) == SendOutcome(True)
    assert asked_for.doubt_channel == "wa" and asked_for.recipient == "ana-id"
    assert await sender.send_outcome(booked) == SendOutcome(True), "an appointment stays on its channel"
    assert asked == [""] and [to for to, _ in reg.got()["acme/tg"]] == ["ana-id", "ana-id"]


async def test_an_exception_of_the_channel_goes_out_when_nobody_reports_it():
    reg = Registry()
    reg.rows[("acme", "tg")].channel.answer = ConnectionError(SECRET)
    with pytest.raises(ConnectionError):
        await RoutingReminderSender(reg, People(ana_id="tg"), message=as_message).send_outcome(row())


async def test_the_shared_half_is_not_a_sender():
    with pytest.raises(NotImplementedError):
        await senders._OnChannel(as_message, None, None).send_outcome(row())


# ── by e-mail ────────────────────────────────────────────────────────────────────────────

class Mailer:
    def __init__(self, answer=SendOutcome(True)) -> None:
        self.answer, self.sent = answer, []

    def addresses(self, stored):
        assert stored, "an empty field is not read"
        return [a for a in stored.split(";") if "@" in a]

    def event(self, **fields):
        return fields

    async def deliver(self, to, subject, body, event):
        self.sent.append((to, subject, body, event))
        return self.answer


def by_mail(mailer, **over):
    kw = dict(clock=WallClock("Asia/Tokyo"), subject="Your visit", duration_minutes=40,
              organizer_email="desk@example.com")
    return EmailReminderSender(mailer, **{**kw, **over})


async def test_an_appointment_goes_with_an_event_at_the_right_instant():
    mailer = Mailer()
    r = row("a@example.com;b@example.com", start_at=NOON, location="room 2")
    assert await by_mail(mailer).send(r) is True
    (to, subject, body, event), = mailer.sent
    assert (to, subject, body) == (["a@example.com", "b@example.com"], "Your visit", "see you at six")
    assert event["dtstart"].astimezone(timezone.utc) == datetime(2031, 5, 6, 3, 0, tzinfo=timezone.utc)
    assert event["dtend"] - event["dtstart"] == timedelta(minutes=40)
    assert (event["uid"], event["attendees"], event["location"], event["organizer_email"]) == \
        ("r1", to, "room 2", "desk@example.com")


@pytest.mark.parametrize("over, start", [({}, None), ({"with_event": False}, NOON)], ids=["no-start", "off"])
async def test_otherwise_only_the_text_goes(over, start):
    mailer = Mailer()
    await by_mail(mailer, **over).send(row("a@example.com", start_at=start))
    assert mailer.sent[0][3] is None


async def test_a_failed_mail_is_a_class_and_no_address_is_no_recipient():
    mailer = Mailer(SendOutcome(False, "550 a@example.com refused"))
    assert await by_mail(mailer).send_outcome(row("a@example.com")) == SendOutcome(False, "other")
    for nobody in ("", "not an address"):
        assert await by_mail(mailer).send_outcome(row(nobody)) == SendOutcome(False, "no_recipient")
    assert len(mailer.sent) == 1
    with pytest.raises(ValueError, match="duration_minutes"):
        by_mail(mailer, duration_minutes=float("nan"))


#: The server may have taken the message, and nobody read its answer.
LOST = SendOutcome(False, "transport", permanent=True, reason="answer_lost")


@pytest.mark.parametrize("answer, said", [
    (LOST, LOST),
    (SendOutcome(False, "550 a@example.com", permanent=True), SendOutcome(False, "other", permanent=True)),
    (SendOutcome(False, "transport", reason="busy"), SendOutcome(False, "transport", reason="busy")),
    (SendOutcome(False, rehearsed=True), SendOutcome(False, rehearsed=True)),
    (SendOutcome(True, rehearsed=True), SendOutcome(False, rehearsed=True)),
], ids=["answer lost", "refused for good", "a reason alone", "rehearsed", "rehearsed and ok"])
async def test_what_the_mailer_says_of_a_send_is_what_the_sender_answers(answer, said):
    assert await by_mail(Mailer(answer)).send_outcome(row("a@example.com")) == said
    assert await by_mail(Mailer(answer)).send(row("a@example.com")) is False


@pytest.mark.parametrize("answer, said", [
    (SendOutcome(True, "transport", permanent=True, reason="answer_lost"), SendOutcome(True)),
    (SendOutcome(True, self_settled=True), SendOutcome(True)),
    (SendOutcome(False, rehearsed=True, self_settled=True), SendOutcome(False, rehearsed=True)),
    (SendOutcome(False, "transport", self_settled=True), SendOutcome(False, "transport")),
    (SendOutcome(False, "transport", permanent="yes", rehearsed="no"), SendOutcome(False, "transport")),
    (SendOutcome(False, "transport", permanent=1, rehearsed=1), SendOutcome(False, "transport")),
    (SendOutcome(False, "transport", reason=ConnectionError(SECRET)), SendOutcome(False, "transport")),
], ids=["delivery", "settled", "settled rehearsal", "settled failure", "words", "ones", "error as reason"])
async def test_a_mailer_settles_no_row_and_only_true_says_permanent_or_rehearsed(answer, said):
    assert await by_mail(Mailer(answer)).send_outcome(row("a@example.com")) == said


@pytest.mark.parametrize("answer, said", [
    (None, SendOutcome(False, "other")), (object(), SendOutcome(False, "other")),
    (SimpleNamespace(ok=False), SendOutcome(False, "other")), (SimpleNamespace(ok=True), SendOutcome(True)),
    (SimpleNamespace(error="transport", reason=None), SendOutcome(False, "transport")),
    (SimpleNamespace(ok=False, error="transport", permanent=True, reason="answer_lost"), LOST),
], ids=["nothing", "no field", "no error", "ok alone", "no ok", "another class"])
async def test_an_answer_of_the_mailer_that_leaves_a_field_out_is_read_the_careful_way(answer, said):
    assert await by_mail(Mailer(answer)).send_outcome(row("a@example.com")) == said


@pytest.mark.parametrize("error", rem.VALID_REMINDER_ERRORS)
async def test_a_failure_the_mailer_does_not_call_permanent_never_is(error):
    """Whatever its class: a mail refused for now is tried again, and giving up on it would lose it."""
    assert await by_mail(Mailer(SendOutcome(False, error))).send_outcome(row("a@example.com")) == \
        SendOutcome(False, error)


async def test_a_mailer_that_raises_has_not_answered():
    """The worker reads the exception as a failure, says it, and tries again."""
    class Raises(Mailer):
        async def deliver(self, *args):
            raise ConnectionError(SECRET)
    with pytest.raises(ConnectionError):
        await by_mail(Raises()).send_outcome(row("a@example.com"))


# ── nothing leaves ───────────────────────────────────────────────────────────────────────

async def test_a_rehearsal_is_not_a_delivery_unless_asked_to_say_so(caplog):
    caplog.set_level(logging.INFO)
    sender = LoggingReminderSender()
    assert await sender.send(row()) is False
    assert await sender.send_outcome(row()) == SendOutcome(False, rehearsed=True)
    assert await LoggingReminderSender(as_delivered="yes").send(row()) is False
    assert await LoggingReminderSender(as_delivered=True, digest=lambda v: "d1gest").send(row()) is True
    assert "event=reminder_would_send id=r1 to_sha=- " in caplog.text and "to_sha=d1gest" in caplog.text
    assert "chars=14" in caplog.text and "ana-id" not in caplog.text and "see you" not in caplog.text


def test_the_default_answer_is_neither_permanent_nor_settled_nor_a_rehearsal():
    assert SendOutcome(True) == SendOutcome(True, "", False, "", False, False)
    assert rem.ERROR_OTHER in rem.VALID_REMINDER_ERRORS

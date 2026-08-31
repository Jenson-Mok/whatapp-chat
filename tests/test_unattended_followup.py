import importlib.util
import json
import time
from pathlib import Path


HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
spec = importlib.util.spec_from_file_location(
    "engine", ROOT / "wa_autoreply.py"
)
engine = importlib.util.module_from_spec(spec)
spec.loader.exec_module(engine)

ledger = HERE / "test-tmp" / "unattended-followup-test.json"
ledger.parent.mkdir(exist_ok=True)
ledger.unlink(missing_ok=True)
engine.cfg = {
    "max_message_age_minutes": 10,
    "unattended_followup": {
        "enabled": True,
        "delay_minutes": 60,
        "message": "FIXED TERM",
        "include_private": True,
        "include_groups": True,
        "china_country_code": "86",
        "excluded_china_numbers": ["+86 138 0000 0002"],
        "require_group_mentions": True,
        "pending_file": "tests/test-tmp/unattended-followup-test.json",
    },
}

now = time.time()

# Secondary mode is exclusive and schedules instead of invoking the main AI path.
engine.process_message({
    "Chat": "61400000001@s.whatsapp.net",
    "ChatName": "Private customer",
    "Text": "Hello",
    "FromMe": False,
    "Timestamp": now,
    "MsgID": "p1",
}, {}, dry_run=False)
state = json.loads(ledger.read_text(encoding="utf-8"))
first_due = state["pending"]["61400000001@s.whatsapp.net"]["due_at"]

# A later customer burst updates the latest ID but must not postpone the deadline.
engine.process_message({
    "Chat": "61400000001@s.whatsapp.net",
    "ChatName": "Private customer",
    "Text": "One more detail",
    "FromMe": False,
    "Timestamp": now + 30,
    "MsgID": "p2",
}, {}, dry_run=False)
state = json.loads(ledger.read_text(encoding="utf-8"))
record = state["pending"]["61400000001@s.whatsapp.net"]
assert record["due_at"] == first_due
assert record["latest_msg_id"] == "p2"

# A manual outgoing message cancels the secondary reminder.
engine.process_message({
    "Chat": "61400000001@s.whatsapp.net",
    "Text": "I will handle this",
    "FromMe": True,
    "Timestamp": now + 60,
    "MsgID": "staff1",
}, {}, dry_run=False)
state = json.loads(ledger.read_text(encoding="utf-8"))
assert "61400000001@s.whatsapp.net" not in state["pending"]

# Group messages from +86 colleagues cancel; foreign customers schedule.
group = "120363000000000000@g.us"
engine.process_message({
    "Chat": group,
    "ChatName": "Test group",
    "SenderJID": "61411111111@s.whatsapp.net",
    "Text": "Customer question",
    "FromMe": False,
    "Timestamp": now,
    "MsgID": "g1",
}, {}, dry_run=False)
assert group in json.loads(ledger.read_text(encoding="utf-8"))["pending"]
engine.process_message({
    "Chat": group,
    "ChatName": "Test group",
    "SenderJID": "8613800000001@s.whatsapp.net",
    "Text": "Chinese colleague replied",
    "FromMe": False,
    "Timestamp": now + 60,
    "MsgID": "gstaff",
}, {}, dry_run=False)
assert group not in json.loads(ledger.read_text(encoding="utf-8"))["pending"]

# Mention extraction keeps China numbers and honors the exclusion list.
original_wacli = engine.wacli
engine.wacli = lambda args, timeout=90: (0, json.dumps({
    "success": True,
    "data": {"Participants": [
        {"JID": "8613800000001@s.whatsapp.net"},
        {"JID": "8613800000002@s.whatsapp.net"},
        {"JID": "61411111111@s.whatsapp.net"},
    ]},
}), "")
assert engine.group_china_mentions(group) == ["8613800000001"]
engine.wacli = original_wacli

# A due private reminder sends exactly the fixed term and is marked handled.
engine.schedule_unattended_followup(
    "61400000002@s.whatsapp.net", "Due", "", "due1", ts_raw=now - 3700
)
sent = []
original_send = engine.send_command
engine.send_command = lambda args, timeout=120: (sent.append(args) or (0, "", ""))
assert engine.process_due_unattended_followups() == 1
engine.send_command = original_send
assert sent[0][-1] == "FIXED TERM"
state = json.loads(ledger.read_text(encoding="utf-8"))
assert "due1" in state["handled_ids"]

ledger.unlink(missing_ok=True)
print("UNATTENDED_FOLLOWUP_TESTS_OK")

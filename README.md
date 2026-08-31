# WhatsApp Auto-Reply Engine

A Windows-oriented WhatsApp sales auto-reply engine built around `wacli`. It receives live webhook events, drafts contextual replies through an OpenAI-compatible API, sends approved files, persists lead memory, reconciles missed messages, and recovers safely from authentication, proxy, AI, and store-lock failures.

## Main capabilities

- Individual-chat AI replies with configurable business SOP rules.
- Conversation context and durable lead-stage memory.
- Image/OCR integration with optional ModLens support.
- Approved material/catalog dispatch with duplicate-send protection.
- Persistent retry queue and missed-webhook reconciliation.
- Authentication, proxy, AI and queue health reporting.
- Duplicate-instance and duplicate-reply guards.
- Optional one-hour unattended mode:
  - pauses the main auto-reply mode while enabled;
  - starts from the first unanswered customer message in private chats or groups;
  - cancels when the paired account, or a China-number colleague in a group, intervenes;
  - sends a fixed message after the configured delay;
  - mentions eligible China-number group members except configured exclusions.

## Security notice

The repository intentionally excludes API keys, WhatsApp session databases, authentication backups, customer messages, lead memory, logs, health files and private sales assets. Never commit those files.

## Setup

1. Install Python 3.10+ and a compatible `wacli` binary.
2. Copy `wa_autoreply_config.example.json` to `wa_autoreply_config.json`.
3. Copy `sop_prompt.example.txt` to `sop_prompt.txt` and customize the approved sales rules.
4. Copy `materials.example.json` to `materials.json`, then add only local approved asset paths.
5. Put the AI API key in the file configured by `openai_key_file` (the default is `deepseek_key.txt`). This file is ignored by Git.
6. Pair `wacli` with the intended WhatsApp account.

Run:

```powershell
python .\wa_autoreply.py check
python .\wa_autoreply.py start
```

Offline demo:

```powershell
python .\wa_autoreply.py demo
```

Test:

```powershell
python .\tests\test_unattended_followup.py
```

## One-hour unattended mode

Configure `unattended_followup` in `wa_autoreply_config.json`:

```json
{
  "enabled": true,
  "delay_minutes": 60,
  "message": "Your fixed follow-up text",
  "include_private": true,
  "include_groups": true,
  "china_country_code": "86",
  "excluded_china_numbers": ["8613800000000"],
  "require_group_mentions": true
}
```

When this switch is enabled, the normal AI auto-reply path and its queue drain are paused by design.

## Files

- `wa_autoreply.py` — engine.
- `wa_autoreply_config.example.json` — sanitized configuration template.
- `sop_prompt.example.txt` — example business reply rules.
- `materials.example.json` — safe asset-registry template.
- `ocr.ps1` — optional Windows OCR helper.
- `tests/test_unattended_followup.py` — offline test for the secondary mode.

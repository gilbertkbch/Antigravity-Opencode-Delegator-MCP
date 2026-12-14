"""OpenCode v2.5.0 interaction parsing and MCP Elicitation bridge."""

from __future__ import annotations

import asyncio
import math
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from typing import Any, Literal

from mcp.server.elicitation import _validate_rendered_properties
from mcp.server.mcpserver import Context

from ..contract.models import PendingInteraction
from .sanitize import sanitize_text

_ALLOWED_STRING_FORMATS = {"email", "uri", "date", "date-time"}


@dataclass(frozen=True, slots=True)
class InteractionResolution:
    """Result of attempting to resolve a pending OpenCode interaction via MCP Elicitation."""

    handled: bool
    action: Literal["accept", "decline", "cancel", "fallback"]
    decision: Literal["once", "always", "reject"] | None = None
    message: str | None = None
    answer: dict[str, Any] | None = None


InteractionCallback = Callable[[PendingInteraction], Awaitable[InteractionResolution]]


def _sanitize_value(value: Any, extra_secrets: Iterable[str]) -> Any:
    if isinstance(value, str):
        return sanitize_text(value, extra_secrets)
    if isinstance(value, list):
        return [_sanitize_value(item, extra_secrets) for item in value]
    if isinstance(value, dict):
        return {str(k): _sanitize_value(v, extra_secrets) for k, v in value.items()}
    return value


def _is_finite_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def parse_permission_interaction(
    payload: dict[str, Any],
    *,
    fallback_session_id: str = "",
    extra_secrets: Iterable[str] = (),
) -> PendingInteraction | None:
    """Parse an OpenCode `permission.asked` event data or REST permission item."""
    if not isinstance(payload, dict):
        return None
    req_id = str(payload.get("id") or payload.get("requestID") or "").strip()
    if not req_id:
        return None
    session_id = str(payload.get("sessionID") or fallback_session_id or "").strip()
    action = sanitize_text(str(payload.get("action") or "action"), extra_secrets)
    raw_resources = payload.get("resources")
    resources = [
        sanitize_text(str(r), extra_secrets)
        for r in (raw_resources if isinstance(raw_resources, list) else [])
        if str(r).strip()
    ]
    raw_msg = payload.get("message")
    message = sanitize_text(str(raw_msg).strip(), extra_secrets) if isinstance(raw_msg, str) and raw_msg.strip() else None

    if resources:
        preview = ", ".join(resources[:3])
        if len(resources) > 3:
            preview += f" (+{len(resources) - 3} more)"
        title = f"Permission required: {action} ({preview})"
    else:
        title = f"Permission required: {action}"

    return PendingInteraction(
        kind="permission",
        request_id=req_id,
        session_id=session_id,
        title=sanitize_text(title, extra_secrets),
        action=action,
        resources=resources,
        message=message,
    )


def parse_form_interaction(
    payload: dict[str, Any],
    *,
    fallback_session_id: str = "",
    extra_secrets: Iterable[str] = (),
) -> PendingInteraction | None:
    """Parse an OpenCode `form.created` event data or REST `Form.Info` item."""
    if not isinstance(payload, dict):
        return None
    form_obj = payload.get("form") if isinstance(payload.get("form"), dict) else payload
    if not isinstance(form_obj, dict):
        return None
    form_id = str(form_obj.get("id") or "").strip()
    if not form_id:
        return None
    session_id = str(form_obj.get("sessionID") or payload.get("sessionID") or fallback_session_id or "").strip()
    title = sanitize_text(str(form_obj.get("title") or "OpenCode requires input"), extra_secrets)
    raw_fields = form_obj.get("fields")
    fields = [
        _sanitize_value(f, extra_secrets)
        for f in (raw_fields if isinstance(raw_fields, list) else [])
        if isinstance(f, dict)
    ]
    return PendingInteraction(
        kind="form",
        request_id=form_id,
        session_id=session_id,
        title=title,
        fields=fields,
    )


def build_permission_elicitation(interaction: PendingInteraction) -> tuple[str, dict[str, Any]]:
    """Build an MCP `elicit_form` message and spec-valid schema for a permission request."""
    lines = [f"OpenCode requested permission: **{interaction.action or 'action'}**"]
    if interaction.resources:
        lines.append("Resources: " + ", ".join(interaction.resources))
    if interaction.message:
        lines.append(f"Details: {interaction.message}")
    msg = "\n".join(lines)

    schema: dict[str, Any] = {
        "type": "object",
        "properties": {
            "decision": {
                "type": "string",
                "title": "Decision",
                "description": "Allow this action once, always allow it, or reject it.",
                "oneOf": [
                    {"const": "once", "title": "Allow once"},
                    {"const": "always", "title": "Always allow"},
                    {"const": "reject", "title": "Reject"},
                ],
                "default": "once",
            },
            "message": {
                "type": "string",
                "title": "Reason / Note (optional)",
                "description": "Optional note sent to OpenCode (useful when rejecting).",
            },
        },
        "required": ["decision"],
    }
    _validate_rendered_properties(schema)
    return msg, schema


def _option_entries(raw_options: Any) -> list[dict[str, str]]:
    if not isinstance(raw_options, list):
        return []
    entries: list[dict[str, str]] = []
    for opt in raw_options:
        if not isinstance(opt, dict):
            continue
        val = opt.get("value")
        if not isinstance(val, str) or not val:
            continue
        label = opt.get("label")
        title = label if isinstance(label, str) and label.strip() else val
        entries.append({"const": val, "title": title})
    return entries


def build_form_elicitation(
    interaction: PendingInteraction,
) -> tuple[Literal["form", "url", "unsupported"], str, dict[str, Any] | str]:
    """Translate an OpenCode `Form.Info` into an MCP Elicitation form/URL spec or `"unsupported"`."""
    visible_fields = [f for f in interaction.fields if not f.get("hidden")]
    if not visible_fields:
        return "unsupported", interaction.title, {}

    for field in visible_fields:
        when = field.get("when")
        if isinstance(when, list) and len(when) > 0:
            return "unsupported", interaction.title, {}
        if field.get("custom") is True and field.get("options"):
            return "unsupported", interaction.title, {}

    external_fields = [f for f in visible_fields if f.get("type") == "external"]
    if external_fields:
        if len(visible_fields) == 1:
            ext = external_fields[0]
            url = ext.get("url")
            if isinstance(url, str) and url.strip():
                parts = [interaction.title]
                if isinstance(ext.get("title"), str) and ext["title"].strip():
                    parts.append(ext["title"].strip())
                if isinstance(ext.get("description"), str) and ext["description"].strip():
                    parts.append(ext["description"].strip())
                return "url", "\n".join(parts), url.strip()
        return "unsupported", interaction.title, {}

    properties: dict[str, dict[str, Any]] = {}
    required: list[str] = []

    for field in visible_fields:
        key = field.get("key")
        ftype = field.get("type")
        if not isinstance(key, str) or not key.strip() or not isinstance(ftype, str):
            return "unsupported", interaction.title, {}

        prop: dict[str, Any] = {}
        if isinstance(field.get("title"), str) and field["title"].strip():
            prop["title"] = field["title"].strip()
        if isinstance(field.get("description"), str) and field["description"].strip():
            prop["description"] = field["description"].strip()

        if ftype == "string":
            options = _option_entries(field.get("options"))
            prop["type"] = "string"
            if options:
                prop["oneOf"] = options
                if isinstance(field.get("default"), str) and any(o["const"] == field["default"] for o in options):
                    prop["default"] = field["default"]
            else:
                fmt = field.get("format")
                if isinstance(fmt, str) and fmt in _ALLOWED_STRING_FORMATS:
                    prop["format"] = fmt
                min_len = field.get("minLength")
                if isinstance(min_len, int) and not isinstance(min_len, bool) and min_len >= 0:
                    prop["minLength"] = min_len
                max_len = field.get("maxLength")
                if isinstance(max_len, int) and not isinstance(max_len, bool) and max_len >= 0:
                    prop["maxLength"] = max_len
                if isinstance(field.get("default"), str):
                    prop["default"] = field["default"]
        elif ftype in {"number", "integer"}:
            prop["type"] = ftype
            if _is_finite_number(field.get("minimum")):
                prop["minimum"] = field["minimum"]
            if _is_finite_number(field.get("maximum")):
                prop["maximum"] = field["maximum"]
            if _is_finite_number(field.get("default")):
                prop["default"] = int(field["default"]) if ftype == "integer" else field["default"]
        elif ftype == "boolean":
            prop["type"] = "boolean"
            if isinstance(field.get("default"), bool):
                prop["default"] = field["default"]
        elif ftype == "multiselect":
            options = _option_entries(field.get("options"))
            if not options:
                return "unsupported", interaction.title, {}
            prop["type"] = "array"
            prop["items"] = {"anyOf": options}
            min_items = field.get("minItems")
            if isinstance(min_items, int) and not isinstance(min_items, bool) and min_items >= 0:
                prop["minItems"] = min_items
            max_items = field.get("maxItems")
            if isinstance(max_items, int) and not isinstance(max_items, bool) and max_items >= 0:
                prop["maxItems"] = max_items
            default_vals = field.get("default")
            if isinstance(default_vals, list) and all(isinstance(v, str) for v in default_vals):
                valid_set = {o["const"] for o in options}
                filtered = [v for v in default_vals if v in valid_set]
                if filtered:
                    prop["default"] = filtered
        else:
            return "unsupported", interaction.title, {}

        properties[key] = prop
        if field.get("required") is True:
            required.append(key)

    schema: dict[str, Any] = {"type": "object", "properties": properties}
    if required:
        schema["required"] = required

    try:
        _validate_rendered_properties(schema)
    except TypeError:
        return "unsupported", interaction.title, {}

    return "form", interaction.title, schema


def make_mcp_interaction_handler(ctx: Context | None) -> InteractionCallback | None:
    """Create an MCP Elicitation handler bound to `ctx`, or `None` if unsupported."""
    if ctx is None:
        return None
    try:
        caps = ctx.client_capabilities
    except Exception:
        return None
    elicit_cap = caps.elicitation if caps is not None else None
    if elicit_cap is None:
        return None

    supports_form = elicit_cap.form is not None or elicit_cap.url is None
    supports_url = elicit_cap.url is not None
    if not (supports_form or supports_url):
        return None

    async def handle(interaction: PendingInteraction) -> InteractionResolution:
        session = ctx.request_context.session
        related_id = ctx.request_id

        if interaction.kind == "permission":
            if not supports_form:
                return InteractionResolution(handled=False, action="fallback")
            msg, schema = build_permission_elicitation(interaction)
            try:
                result = await session.elicit_form(
                    message=msg,
                    requested_schema=schema,
                    related_request_id=related_id,
                )
            except asyncio.CancelledError:
                raise
            except Exception:
                return InteractionResolution(handled=False, action="fallback")

            if result.action == "accept" and isinstance(result.content, dict):
                raw_dec = str(result.content.get("decision") or "reject")
                decision: Literal["once", "always", "reject"] = (
                    raw_dec if raw_dec in {"once", "always", "reject"} else "reject"  # type: ignore[assignment]
                )
                raw_note = result.content.get("message")
                note = str(raw_note).strip() if isinstance(raw_note, str) and raw_note.strip() else None
                return InteractionResolution(
                    handled=True,
                    action="accept",
                    decision=decision,
                    message=note,
                )
            action_str: Literal["decline", "cancel"] = "decline" if result.action == "decline" else "cancel"
            return InteractionResolution(
                handled=True,
                action=action_str,
                decision="reject",
                message=f"User {action_str}d permission request in Antigravity.",
            )

        mode, msg, payload = build_form_elicitation(interaction)
        if mode == "unsupported":
            return InteractionResolution(handled=False, action="fallback")

        if mode == "url":
            if not supports_url or not isinstance(payload, str):
                return InteractionResolution(handled=False, action="fallback")
            try:
                result = await session.elicit_url(
                    message=msg,
                    url=payload,
                    elicitation_id=interaction.request_id,
                    related_request_id=related_id,
                )
            except asyncio.CancelledError:
                raise
            except Exception:
                return InteractionResolution(handled=False, action="fallback")

            if result.action == "accept":
                visible_fields = [f for f in interaction.fields if not f.get("hidden")]
                ext_key = str(visible_fields[0].get("key") or "external") if visible_fields else "external"
                return InteractionResolution(
                    handled=True,
                    action="accept",
                    answer={ext_key: "completed"},
                )
            action_url: Literal["decline", "cancel"] = "decline" if result.action == "decline" else "cancel"
            return InteractionResolution(handled=True, action=action_url)

        if not supports_form or not isinstance(payload, dict):
            return InteractionResolution(handled=False, action="fallback")
        try:
            result = await session.elicit_form(
                message=msg,
                requested_schema=payload,
                related_request_id=related_id,
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            return InteractionResolution(handled=False, action="fallback")

        if result.action == "accept" and isinstance(result.content, dict):
            return InteractionResolution(handled=True, action="accept", answer=dict(result.content))
        action_form: Literal["decline", "cancel"] = "decline" if result.action == "decline" else "cancel"
        return InteractionResolution(handled=True, action=action_form)

    return handle

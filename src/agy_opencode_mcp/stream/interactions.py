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

_ALLOWED_STRING_FORMATS = frozenset({"email", "uri", "date", "date-time"})

FormElicitation = tuple[Literal["form", "url", "unsupported"], str, dict[str, Any] | str]


@dataclass(frozen=True, slots=True)
class InteractionResolution:
    """Result of attempting to resolve a pending OpenCode interaction via MCP Elicitation."""

    handled: bool
    action: Literal["accept", "decline", "cancel", "fallback"]
    decision: Literal["once", "always", "reject"] | None = None
    message: str | None = None
    answer: dict[str, Any] | None = None


InteractionCallback = Callable[[PendingInteraction], Awaitable[InteractionResolution]]

_FALLBACK = InteractionResolution(handled=False, action="fallback")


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


def _non_negative_int(value: Any) -> int | None:
    if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
        return value
    return None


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

    title = _permission_title(action, resources)
    return PendingInteraction(
        kind="permission",
        request_id=req_id,
        session_id=session_id,
        title=sanitize_text(title, extra_secrets),
        action=action,
        resources=resources,
        message=message,
    )


def _permission_title(action: str, resources: list[str]) -> str:
    if not resources:
        return f"Permission required: {action}"
    preview = ", ".join(resources[:3])
    if len(resources) > 3:
        preview += f" (+{len(resources) - 3} more)"
    return f"Permission required: {action} ({preview})"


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


def _unsupported_form(interaction: PendingInteraction) -> FormElicitation:
    return "unsupported", interaction.title, {}


def _has_unsupported_modifiers(field: dict[str, Any]) -> bool:
    when = field.get("when")
    if isinstance(when, list) and when:
        return True
    return field.get("custom") is True and bool(field.get("options"))


def _build_external_elicitation(
    interaction: PendingInteraction,
    visible_fields: list[dict[str, Any]],
) -> FormElicitation | None:
    if not any(field.get("type") == "external" for field in visible_fields):
        return None
    if len(visible_fields) != 1:
        return _unsupported_form(interaction)
    external = visible_fields[0]
    url = external.get("url")
    if not isinstance(url, str) or not url.strip():
        return _unsupported_form(interaction)
    parts = [interaction.title, *_base_property(external).values()]
    return "url", "\n".join(parts), url.strip()


def _base_property(field: dict[str, Any]) -> dict[str, Any]:
    prop: dict[str, Any] = {}
    for key in ("title", "description"):
        value = field.get(key)
        if isinstance(value, str) and value.strip():
            prop[key] = value.strip()
    return prop


def _string_property(field: dict[str, Any]) -> dict[str, Any]:
    prop: dict[str, Any] = {"type": "string"}
    options = _option_entries(field.get("options"))
    if options:
        prop["oneOf"] = options
        default = field.get("default")
        if isinstance(default, str) and any(option["const"] == default for option in options):
            prop["default"] = default
        return prop
    fmt = field.get("format")
    if isinstance(fmt, str) and fmt in _ALLOWED_STRING_FORMATS:
        prop["format"] = fmt
    for key in ("minLength", "maxLength"):
        limit = _non_negative_int(field.get(key))
        if limit is not None:
            prop[key] = limit
    if isinstance(field.get("default"), str):
        prop["default"] = field["default"]
    return prop


def _numeric_property(field: dict[str, Any], ftype: str) -> dict[str, Any]:
    prop: dict[str, Any] = {"type": ftype}
    if _is_finite_number(field.get("minimum")):
        prop["minimum"] = field["minimum"]
    if _is_finite_number(field.get("maximum")):
        prop["maximum"] = field["maximum"]
    if _is_finite_number(field.get("default")):
        prop["default"] = int(field["default"]) if ftype == "integer" else field["default"]
    return prop


def _boolean_property(field: dict[str, Any]) -> dict[str, Any]:
    prop: dict[str, Any] = {"type": "boolean"}
    if isinstance(field.get("default"), bool):
        prop["default"] = field["default"]
    return prop


def _multiselect_property(field: dict[str, Any]) -> dict[str, Any] | None:
    options = _option_entries(field.get("options"))
    if not options:
        return None
    prop: dict[str, Any] = {"type": "array", "items": {"anyOf": options}}
    for key in ("minItems", "maxItems"):
        limit = _non_negative_int(field.get(key))
        if limit is not None:
            prop[key] = limit
    default_vals = field.get("default")
    if isinstance(default_vals, list) and all(isinstance(v, str) for v in default_vals):
        valid_values = {option["const"] for option in options}
        filtered = [value for value in default_vals if value in valid_values]
        if filtered:
            prop["default"] = filtered
    return prop


def _integer_property(field: dict[str, Any]) -> dict[str, Any]:
    return _numeric_property(field, "integer")


def _number_property(field: dict[str, Any]) -> dict[str, Any]:
    return _numeric_property(field, "number")


_FIELD_BUILDERS: dict[str, Callable[[dict[str, Any]], dict[str, Any] | None]] = {
    "string": _string_property,
    "number": _number_property,
    "integer": _integer_property,
    "boolean": _boolean_property,
    "multiselect": _multiselect_property,
}


def _build_field_property(field: dict[str, Any]) -> tuple[str, dict[str, Any]] | None:
    key = field.get("key")
    ftype = field.get("type")
    if not isinstance(key, str) or not key.strip() or not isinstance(ftype, str):
        return None
    builder = _FIELD_BUILDERS.get(ftype)
    if builder is None:
        return None
    extra = builder(field)
    if extra is None:
        return None
    prop = _base_property(field)
    prop.update(extra)
    return key, prop


def _build_form_schema(visible_fields: list[dict[str, Any]]) -> dict[str, Any] | None:
    properties: dict[str, dict[str, Any]] = {}
    required: list[str] = []
    for field in visible_fields:
        built = _build_field_property(field)
        if built is None:
            return None
        key, prop = built
        properties[key] = prop
        if field.get("required") is True:
            required.append(key)
    schema: dict[str, Any] = {"type": "object", "properties": properties}
    if required:
        schema["required"] = required
    try:
        _validate_rendered_properties(schema)
    except TypeError:
        return None
    return schema


def build_form_elicitation(interaction: PendingInteraction) -> FormElicitation:
    """Translate an OpenCode `Form.Info` into an MCP Elicitation form/URL spec or `"unsupported"`."""
    visible_fields = [field for field in interaction.fields if not field.get("hidden")]
    if not visible_fields or any(_has_unsupported_modifiers(field) for field in visible_fields):
        return _unsupported_form(interaction)

    external = _build_external_elicitation(interaction, visible_fields)
    if external is not None:
        return external

    schema = _build_form_schema(visible_fields)
    if schema is None:
        return _unsupported_form(interaction)
    return "form", interaction.title, schema


async def _call_elicit(call: Callable[[], Awaitable[Any]]) -> Any | None:
    try:
        return await call()
    except asyncio.CancelledError:
        raise
    except Exception:
        return None


async def _elicit_form(
    session: Any,
    *,
    message: str,
    schema: dict[str, Any],
    related_id: Any,
) -> Any | None:
    return await _call_elicit(
        lambda: session.elicit_form(message=message, requested_schema=schema, related_request_id=related_id)
    )


def _resolution_for_non_accept(action: str) -> InteractionResolution:
    normalized: Literal["decline", "cancel"] = "decline" if action == "decline" else "cancel"
    return InteractionResolution(handled=True, action=normalized)


async def _resolve_permission(
    session: Any,
    interaction: PendingInteraction,
    related_id: Any,
) -> InteractionResolution:
    msg, schema = build_permission_elicitation(interaction)
    result = await _elicit_form(session, message=msg, schema=schema, related_id=related_id)
    if result is None:
        return _FALLBACK
    if result.action == "accept" and isinstance(result.content, dict):
        content = result.content
        raw_decision = str(content.get("decision") or "reject")
        decision: Literal["once", "always", "reject"] = (
            raw_decision if raw_decision in {"once", "always", "reject"} else "reject"  # type: ignore[assignment]
        )
        raw_note = content.get("message")
        note = str(raw_note).strip() if isinstance(raw_note, str) and raw_note.strip() else None
        return InteractionResolution(handled=True, action="accept", decision=decision, message=note)
    non_accept = _resolution_for_non_accept(result.action)
    return InteractionResolution(
        handled=True,
        action=non_accept.action,
        decision="reject",
        message=f"User {non_accept.action}d permission request in Antigravity.",
    )


async def _resolve_url(
    session: Any,
    interaction: PendingInteraction,
    related_id: Any,
    message: str,
    url: str,
) -> InteractionResolution:
    result = await _call_elicit(
        lambda: session.elicit_url(
            message=message,
            url=url,
            elicitation_id=interaction.request_id,
            related_request_id=related_id,
        )
    )
    if result is None:
        return _FALLBACK
    if result.action == "accept":
        visible_fields = [field for field in interaction.fields if not field.get("hidden")]
        ext_key = str(visible_fields[0].get("key") or "external") if visible_fields else "external"
        return InteractionResolution(handled=True, action="accept", answer={ext_key: "completed"})
    return _resolution_for_non_accept(result.action)


async def _resolve_form(
    session: Any,
    related_id: Any,
    message: str,
    schema: dict[str, Any],
) -> InteractionResolution:
    result = await _elicit_form(session, message=message, schema=schema, related_id=related_id)
    if result is None:
        return _FALLBACK
    if result.action == "accept" and isinstance(result.content, dict):
        return InteractionResolution(handled=True, action="accept", answer=dict(result.content))
    return _resolution_for_non_accept(result.action)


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
                return _FALLBACK
            return await _resolve_permission(session, interaction, related_id)

        mode, message, payload = build_form_elicitation(interaction)
        if mode == "url":
            if not supports_url or not isinstance(payload, str):
                return _FALLBACK
            return await _resolve_url(session, interaction, related_id, message, payload)
        if mode == "form":
            if not supports_form or not isinstance(payload, dict):
                return _FALLBACK
            return await _resolve_form(session, related_id, message, payload)
        return _FALLBACK

    return handle

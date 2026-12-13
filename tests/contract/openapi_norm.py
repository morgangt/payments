"""Normalize OpenAPI documents so the contract file and app.openapi() can be compared.

Documentation-only keys (titles, descriptions, examples, defaults, operation summaries) are
dropped; ``$ref`` is resolved; lists without semantic order are sorted.
"""

from __future__ import annotations

import json
from typing import Any

_SCHEMA_KEYS = {
    "type",
    "properties",
    "required",
    "enum",
    "const",
    "format",
    "pattern",
    "minimum",
    "maximum",
    "minLength",
    "maxLength",
    "items",
    "additionalProperties",
    "anyOf",
    "oneOf",
    "allOf",
}
_METHODS = {"get", "post", "put", "patch", "delete", "head", "options"}


def _key(value: Any) -> str:
    return json.dumps(value, sort_keys=True)


class Normalizer:
    def __init__(self, doc: dict[str, Any]) -> None:
        self.doc = doc

    def resolve(self, node: Any) -> Any:
        depth = 0
        while isinstance(node, dict) and "$ref" in node:
            target: Any = self.doc
            for part in node["$ref"].removeprefix("#/").split("/"):
                target = target[part]
            node = target
            depth += 1
            if depth > 20:
                raise ValueError("ref cycle")
        return node

    def schema(self, node: Any) -> Any:
        node = self.resolve(node)
        out: dict[str, Any] = {}
        for key, value in node.items():
            if key not in _SCHEMA_KEYS:
                continue
            if key == "properties":
                out[key] = {name: self.schema(child) for name, child in value.items()}
            elif key == "items":
                out[key] = self.schema(value)
            elif key in {"anyOf", "oneOf", "allOf"}:
                out[key] = sorted((self.schema(v) for v in value), key=_key)
            elif key in {"required", "enum"}:
                out[key] = sorted(value, key=str)
            elif key == "additionalProperties":
                if value is True:
                    continue
                out[key] = value if value is False else self.schema(value)
            else:
                out[key] = value
        return out

    def parameter(self, node: Any) -> dict[str, Any]:
        node = self.resolve(node)
        return {
            "name": node["name"].lower() if node["in"] == "header" else node["name"],
            "in": node["in"],
            "required": node.get("required", False),
            "schema": self.schema(node.get("schema", {})),
        }

    def content(self, node: dict[str, Any]) -> dict[str, Any]:
        return {media: self.schema(body.get("schema", {})) for media, body in node.items()}

    def response(self, node: Any) -> dict[str, Any]:
        node = self.resolve(node)
        headers = {
            name.lower(): {
                "required": self.resolve(h).get("required", False),
                "schema": self.schema(self.resolve(h).get("schema", {})),
            }
            for name, h in node.get("headers", {}).items()
        }
        return {"headers": headers, "content": self.content(node.get("content", {}))}

    def operation(self, node: dict[str, Any]) -> dict[str, Any]:
        body = node.get("requestBody")
        callbacks = {
            name: {expr: self.path_item(item) for expr, item in self.resolve(cb).items()}
            for name, cb in node.get("callbacks", {}).items()
        }
        return {
            "operationId": node.get("operationId"),
            "parameters": sorted((self.parameter(p) for p in node.get("parameters", [])), key=_key),
            "requestBody": None
            if body is None
            else {
                "required": self.resolve(body).get("required", False),
                "content": self.content(self.resolve(body)["content"]),
            },
            "responses": {str(code): self.response(r) for code, r in node["responses"].items()},
            "callbacks": callbacks,
            "security": node.get("security"),
        }

    def path_item(self, node: dict[str, Any]) -> dict[str, Any]:
        return {m: self.operation(op) for m, op in node.items() if m in _METHODS}

    def document(self) -> dict[str, Any]:
        components = self.doc.get("components", {})
        return {
            "openapi": self.doc["openapi"],
            "security": self.doc.get("security"),
            "securitySchemes": {
                name: {k: v for k, v in scheme.items() if k != "description"}
                for name, scheme in components.get("securitySchemes", {}).items()
            },
            "paths": {path: self.path_item(item) for path, item in self.doc["paths"].items()},
        }


def normalize(doc: dict[str, Any]) -> dict[str, Any]:
    return Normalizer(doc).document()

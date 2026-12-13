"""Normalize OpenAPI documents so the contract file and app.openapi() can be compared.

Only annotation keys (titles, descriptions, summaries, tags) are dropped; every other key,
examples and defaults included, takes part in the comparison. ``$ref`` is resolved, path-level
parameters are merged into operations, and lists without semantic order are sorted. A key the
normalizer does not know fails loudly instead of being ignored.
"""

from __future__ import annotations

import json
from typing import Any

_ANNOTATIONS = frozenset({"title", "description", "summary", "$comment", "externalDocs", "tags"})
_SUBSCHEMA = frozenset(
    {"items", "not", "additionalProperties", "contains", "propertyNames", "if", "then", "else"}
)
_SCHEMA_LISTS = frozenset({"anyOf", "oneOf", "allOf"})
_SCHEMA_MAPS = frozenset({"properties", "patternProperties", "$defs"})
_SORTED_LISTS = frozenset({"required", "enum"})
_SCHEMA_VALUES = frozenset(
    {
        "type",
        "const",
        "format",
        "pattern",
        "minimum",
        "maximum",
        "exclusiveMinimum",
        "exclusiveMaximum",
        "multipleOf",
        "minLength",
        "maxLength",
        "minItems",
        "maxItems",
        "uniqueItems",
        "minProperties",
        "maxProperties",
        "default",
        "examples",
        "example",
        "readOnly",
        "writeOnly",
        "deprecated",
        "contentMediaType",
        "contentEncoding",
        "prefixItems",
    }
)
_METHODS = frozenset({"get", "post", "put", "patch", "delete", "head", "options", "trace"})
_PATH_ITEM_KEYS = _METHODS | {"parameters", "servers"} | _ANNOTATIONS
_OPERATION_KEYS = frozenset(
    {
        "operationId",
        "parameters",
        "requestBody",
        "responses",
        "callbacks",
        "security",
        "deprecated",
        "servers",
    }
)


class UnknownKeyError(ValueError):
    pass


def _key(value: Any) -> str:
    return json.dumps(value, sort_keys=True)


def _check(node: dict[str, Any], known: frozenset[str], where: str) -> None:
    unknown = set(node) - known - _ANNOTATIONS - {"$ref"}
    if unknown:
        raise UnknownKeyError(f"{where}: unknown keys {sorted(unknown)}")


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

    def reference(self, node: Any, where: str) -> Any:
        """Resolve a Reference Object, which may only carry annotations next to ``$ref``."""
        if isinstance(node, dict) and "$ref" in node:
            _check(node, frozenset(), f"{where} reference")
        return self.resolve(node)

    def schema(self, node: Any) -> Any:
        if isinstance(node, dict) and "$ref" in node:
            siblings = {k: v for k, v in node.items() if k != "$ref" and k not in _ANNOTATIONS}
            if siblings:
                # JSON Schema 2020-12: keywords next to $ref apply together with the target.
                return self.schema({"allOf": [{"$ref": node["$ref"]}, siblings]})
        node = self.resolve(node)
        if isinstance(node, bool):
            return node
        known = _SUBSCHEMA | _SCHEMA_LISTS | _SCHEMA_MAPS | _SORTED_LISTS | _SCHEMA_VALUES
        _check(node, known, "schema")
        out: dict[str, Any] = {}
        for key, value in node.items():
            if key in _ANNOTATIONS or key == "$ref":
                continue
            if key in _SCHEMA_MAPS:
                out[key] = {name: self.schema(child) for name, child in value.items()}
            elif key in _SUBSCHEMA:
                if key == "additionalProperties" and value is True:
                    continue  # the default
                out[key] = self.schema(value)
            elif key in _SCHEMA_LISTS:
                out[key] = sorted((self.schema(v) for v in value), key=_key)
            elif key in _SORTED_LISTS:
                out[key] = sorted(value, key=_key)
            elif key == "prefixItems":
                out[key] = [self.schema(v) for v in value]
            else:
                out[key] = value
        return out

    def parameter(self, node: Any) -> dict[str, Any]:
        node = self.reference(node, "parameter")
        known = frozenset(
            {
                "name",
                "in",
                "required",
                "schema",
                "deprecated",
                "allowEmptyValue",
                "style",
                "explode",
                "allowReserved",
                "example",
                "examples",
            }
        )
        _check(node, known, f"parameter {node.get('name')}")
        out = {k: v for k, v in node.items() if k in known and k != "schema"}
        if node["in"] == "header":
            out["name"] = node["name"].lower()
        out["required"] = node.get("required", False)
        out["schema"] = self.schema(node.get("schema", {}))
        return out

    def media(self, node: dict[str, Any]) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for media_type, body in node.items():
            _check(body, frozenset({"schema", "example", "examples", "encoding"}), media_type)
            out[media_type] = {
                k: (self.schema(v) if k == "schema" else v)
                for k, v in body.items()
                if k not in _ANNOTATIONS
            }
        return out

    def header(self, node: Any) -> dict[str, Any]:
        node = self.reference(node, "header")
        known = frozenset(
            {"required", "schema", "deprecated", "style", "explode", "example", "examples"}
        )
        _check(node, known, "header")
        out = {k: v for k, v in node.items() if k in known and k != "schema"}
        out["required"] = node.get("required", False)
        out["schema"] = self.schema(node.get("schema", {}))
        return out

    def response(self, node: Any) -> dict[str, Any]:
        node = self.resolve(node)
        _check(node, frozenset({"headers", "content", "links"}), "response")
        return {
            "headers": {
                name.lower(): self.header(h) for name, h in node.get("headers", {}).items()
            },
            "content": self.media(node.get("content", {})),
            "links": node.get("links", {}),
        }

    def operation(self, node: dict[str, Any], inherited: list[Any]) -> dict[str, Any]:
        _check(node, _OPERATION_KEYS, f"operation {node.get('operationId')}")
        params: dict[tuple[str, str], dict[str, Any]] = {}
        for raw in [*inherited, *node.get("parameters", [])]:
            parameter = self.parameter(raw)
            params[(parameter["name"], parameter["in"])] = parameter  # operation wins
        body = node.get("requestBody")
        if body is not None:
            body = self.resolve(body)
            _check(body, frozenset({"required", "content"}), "requestBody")
            body = {"required": body.get("required", False), "content": self.media(body["content"])}
        return {
            "operationId": node.get("operationId"),
            "parameters": sorted(params.values(), key=_key),
            "requestBody": body,
            "responses": {str(code): self.response(r) for code, r in node["responses"].items()},
            "callbacks": {
                name: {expr: self.path_item(item) for expr, item in self.resolve(cb).items()}
                for name, cb in node.get("callbacks", {}).items()
            },
            "security": node.get("security"),
            "deprecated": node.get("deprecated", False),
            "servers": node.get("servers"),
        }

    def path_item(self, node: dict[str, Any]) -> dict[str, Any]:
        _check(node, _PATH_ITEM_KEYS, "path item")
        inherited = node.get("parameters", [])
        out: dict[str, Any] = {
            m: self.operation(op, inherited) for m, op in node.items() if m in _METHODS
        }
        if "servers" in node:
            out["servers"] = node["servers"]
        return out

    def document(self) -> dict[str, Any]:
        components = self.doc.get("components", {})
        _check(
            self.doc,
            frozenset(
                {
                    "openapi",
                    "info",
                    "paths",
                    "components",
                    "security",
                    "servers",
                    "webhooks",
                    "jsonSchemaDialect",
                }
            ),
            "document",
        )
        return {
            "openapi": self.doc["openapi"],
            "servers": self.doc.get("servers"),
            "security": self.doc.get("security"),
            "securitySchemes": {
                name: {k: v for k, v in scheme.items() if k not in _ANNOTATIONS}
                for name, scheme in components.get("securitySchemes", {}).items()
            },
            "paths": {path: self.path_item(item) for path, item in self.doc["paths"].items()},
            "webhooks": self.doc.get("webhooks"),
            "jsonSchemaDialect": self.doc.get("jsonSchemaDialect"),
        }


def normalize(doc: dict[str, Any]) -> dict[str, Any]:
    return Normalizer(doc).document()

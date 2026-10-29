import uuid
from typing import Callable, Any, Optional
import json
import re
from .bounded_regex import RegexLimitError, matching_indices, matching_indices_async
from ._regex_worker import MAX_ITEMS
from meshagent.api.schema import MeshSchema, ElementType, ChildProperty

import logging

logger = logging.getLogger("schema_document")


def tag_name_from_json(json: dict) -> str:
    if len(json.keys()) != 1:
        raise Exception("JSON element must have a single key")

    for k, v in json.items():
        return k

    raise Exception("JSON element must have a single key")


def attributes_from_json(json: dict):
    if len(json.keys()) != 1:
        raise Exception("JSON element must have a single key")

    for k, v in json.items():
        attributes: dict = json[k].copy()
        return attributes

    raise Exception("JSON element must have a single key")


class EventEmitter:
    def __init__(self):
        # A dictionary mapping event names to lists of handler functions
        self._events = {}

    def on(self, event_name):
        """Decorator to register a function as a handler for a given event."""

        def decorator(func):
            if event_name not in self._events:
                self._events[event_name] = []
            self._events[event_name].append(func)
            return func

        return decorator

    def emit(self, event_name, *args, **kwargs):
        """Call all handlers associated with the given event."""
        handlers = self._events.get(event_name, [])
        for handler in handlers:
            handler(*args, **kwargs)


class Element(EventEmitter):
    def __init__(
        self,
        parent: "Element | None",
        data: dict,
        doc: "Document",
        schema: ElementType,
    ):
        super().__init__()

        self._data = {
            "tagName": data["tagName"],
            "attributes": data["attributes"],
            "children": [],
        }
        self._parent = parent
        self._doc = doc
        self._schema = schema

    @property
    def doc(self) -> "Document":
        return self._doc

    def get_elements_by_tag_name(self, tag_name: str) -> list["Element"]:
        return [*(e for e in self.get_children() if e.tag_name == tag_name)]

    def get_node_by_id(self, id: str) -> "Element | None":
        if id == self.id:
            return self

        for child in self.get_children():
            if isinstance(child, Element):
                n = child.get_node_by_id(id)
                if n is not None:
                    return n

        return None

    @property
    def id(self) -> str | None:
        return self["$id"]

    @property
    def tag_name(self) -> str:
        return self._data["tagName"]

    @property
    def parent(self) -> "Element | None":
        return self._parent

    @property
    def schema(self) -> ElementType:
        return self._schema

    def set_attribute(self, name: str, value: Any):
        self.__setitem__(name, value)

    def get_attribute(self, name: str, default: Optional[Any] = None):
        if name in self._data["attributes"]:
            return self._data["attributes"][name]
        return default

    def __getitem__(self, name: str):
        if name in self._data["attributes"]:
            return self._data["attributes"][name]
        return None

    def __setitem__(self, name: str, value) -> None:
        # make sure prop exists
        prop = self._schema.property(name)

        if isinstance(prop, ChildProperty):
            raise Exception(
                "you must add a child element to set values for the property {name}".format(
                    name=prop.name
                )
            )

        # todo: should we aggressively validate data type?

        self.doc._broadcast_changes(
            [{"nodeID": self.id, "setAttributes": {name: value}}]
        )

    def _remove_attribute(self, name: str) -> None:
        self.doc._broadcast_changes(
            [
                {
                    "nodeID": self.id,
                    "removeAttributes": [name],
                }
            ]
        )

    def _ensure_child_valid(self, tag_name: str) -> ElementType:
        if self._schema.child_property_name is None:
            raise Exception("children are not allowed on this element")

        child_schema = self._schema.property(self._schema.child_property_name)
        cp: ChildProperty = child_schema

        if not cp.is_tag_allowed(tag_name=tag_name):
            raise Exception(
                f"cannot add {tag_name} to {self.tag_name}, allowed tags {cp.child_tag_names}".format(
                    tag_name=tag_name, self_tag_name=self.tag_name
                )
            )

        return self._doc._schema.element(tag_name)

    def append_json(self, json: dict) -> "Element":
        tag_name = tag_name_from_json(json)

        attributes = attributes_from_json(json)

        element_type = self.doc.schema.element(tag_name)

        if element_type.child_property_name is not None:
            element = self.append_child(tag_name=tag_name, attributes=attributes)

            if element_type.child_property_name in attributes:
                children = attributes.pop(element_type.child_property_name)

                for child in children:
                    element.append_json(child)

            return element

        else:
            return self.append_child(tag_name=tag_name, attributes=attributes)

    def append_child(self, tag_name: str, attributes: dict = {}) -> "Element":
        child_type = self._ensure_child_valid(tag_name=tag_name)

        for k, v in attributes.items():
            child_type.property(k)

        elementData = {
            "name": tag_name,
            "attributes": {
                "$id": str(uuid.uuid4()),
            },
            "children": self._default_children(tag_name),
        }

        for k, v in attributes.items():
            elementData["attributes"][k] = v

        self.doc._broadcast_changes(
            [
                {
                    "nodeID": self.id,
                    "insertChildren": {"children": [{"element": elementData}]},
                }
            ]
        )
        return self.get_node_by_id(elementData["attributes"]["$id"])

    def insert_child_at(self, index: int, tag_name: str, attributes: dict) -> "Element":
        child_type = self._ensure_child_valid(tag_name=tag_name)

        for k, v in attributes.items():
            child_type.property(k)

        elementData = {
            "name": tag_name,
            "attributes": {
                "$id": str(uuid.uuid4()),
            },
            "children": self._default_children(tag_name),
        }

        for k, v in attributes.items():
            elementData["attributes"][k] = v

        self.doc._broadcast_changes(
            [
                {
                    "nodeID": self.id,
                    "insertChildren": {
                        "index": index,
                        "children": [
                            {
                                "element": elementData,
                            }
                        ],
                    },
                }
            ]
        )
        return self.get_node_by_id(elementData["attributes"]["$id"])

    def insert_child_after(
        self, element: "Element", tag_name: str, attributes: dict
    ) -> "Element":
        child_type = self._ensure_child_valid(tag_name=tag_name)

        for k, v in attributes.items():
            child_type.property(k)

        if element.parent is not None:
            if element.parent.id != self.id:
                raise (Exception("Element does not belong to this node"))

        elementData = {
            "name": tag_name,
            "attributes": {
                "$id": str(uuid.uuid4()),
            },
            "children": self._default_children(tag_name),
        }

        for k, v in attributes.items():
            elementData["attributes"][k] = v

        self.doc._broadcast_changes(
            [
                {
                    "nodeID": self.id,
                    "insertChildren": {
                        "after": element.id,
                        "children": [
                            {
                                "element": elementData,
                            }
                        ],
                    },
                }
            ]
        )
        return self.get_node_by_id(elementData["attributes"]["$id"])

    def _default_children(self, tag_name: str) -> None:
        if tag_name == "text":
            return [{"text": {"delta": []}}]

        return []

    def delete(self) -> None:
        self.doc._broadcast_changes([{"nodeID": self.id, "delete": {}}])

    def get_children(self) -> list["Element | Text"]:
        return self._data["children"]

    def get_children_by_tag_name(self, tag_name: str) -> list["Element"]:
        children = [x for x in self.get_children() if x.tag_name == tag_name]
        return children

    def grep(
        self,
        pattern: str,
        *,
        ignore_case: bool = False,
        before: int = 0,
        after: int = 0,
    ) -> list["Element"]:
        texts: list[str] = []
        indices = matching_indices(
            pattern, self._grep_texts(texts), re.IGNORECASE if ignore_case else 0
        )
        return self._grep_matches({texts[index] for index in indices}, before, after)

    async def grep_async(
        self,
        pattern: str,
        *,
        ignore_case: bool = False,
        before: int = 0,
        after: int = 0,
    ) -> list["Element"]:
        texts: list[str] = []
        indices = await matching_indices_async(
            pattern, self._grep_texts(texts), re.IGNORECASE if ignore_case else 0
        )
        return self._grep_matches({texts[index] for index in indices}, before, after)

    @staticmethod
    def _grep_value_text(value: Any) -> str:
        if isinstance(value, str):
            return value
        if isinstance(value, (dict, list)):
            return json.dumps(value)
        return str(value)

    def _grep_texts(self, texts: list[str]):
        pending = [self]
        while pending:
            element = pending.pop()
            texts.append(element.tag_name)
            yield element.tag_name
            for name, value in element._data["attributes"].items():
                texts.append(name)
                yield name
                if value is not None:
                    text = self._grep_value_text(value)
                    texts.append(text)
                    yield text
            pending.extend(
                child
                for child in reversed(element.get_children())
                if isinstance(child, Element)
            )

    def _grep_matches(
        self,
        matching_texts: set[str],
        before: int,
        after: int,
    ) -> list["Element"]:
        def matches(element: "Element") -> bool:
            if element.tag_name in matching_texts:
                return True
            for name, value in element._data["attributes"].items():
                if name in matching_texts:
                    return True
                if value is not None and self._grep_value_text(value) in matching_texts:
                    return True
            return False

        def add_element(target: "Element") -> None:
            key = target.id if target.id is not None else f"__obj__{id(target)}"
            if key not in seen_ids:
                seen_ids.add(key)
                results.append(target)

        seen_ids: set[str] = set()
        results: list["Element"] = []
        sibling_windows: dict[int, tuple[list[Element], dict[int, int], int]] = {}
        pending = [self]
        while pending:
            element = pending.pop()
            if matches(element):
                if (before > 0 or after > 0) and element.parent is not None:
                    parent_key = id(element.parent)
                    if parent_key not in sibling_windows:
                        children = element.parent.get_children()
                        # A search rooted at one child can request context outside
                        # its input subtree; bound that sibling enumeration too.
                        if len(children) > MAX_ITEMS:
                            raise RegexLimitError(
                                "regular expression context limit exceeded"
                            )
                        siblings = [
                            child for child in children if isinstance(child, Element)
                        ]
                        positions = {id(child): i for i, child in enumerate(siblings)}
                        sibling_windows[parent_key] = siblings, positions, -1
                    siblings, positions, previous_end = sibling_windows[parent_key]
                    index = positions.get(id(element))
                    if index is None:
                        add_element(element)
                    else:
                        # Depth-first traversal visits each parent's children in
                        # order. Context windows therefore move forward, and an
                        # overlapping prefix has already been emitted.
                        start = max(0, index - before, previous_end + 1)
                        end = min(len(siblings) - 1, index + after)
                        for sibling in siblings[start : end + 1]:
                            add_element(sibling)
                        if start <= end:
                            sibling_windows[parent_key] = siblings, positions, end
                else:
                    add_element(element)
            pending.extend(
                child
                for child in reversed(element.get_children())
                if isinstance(child, Element)
            )
        return results

    def to_json(self, include_ids: bool = False) -> dict:
        props = dict()

        for k, v in self._data["attributes"].items():
            if k != "$id" or include_ids:
                props[k] = v

        if self._schema.child_property_name is not None:
            props[self._schema.child_property_name] = list(
                map(lambda x: x.to_json(include_ids=include_ids), self.get_children())
            )

        return {self.tag_name: props}


class Text(EventEmitter):
    def __init__(self, parent: Element, data: dict, doc: "Document"):
        super().__init__()

        self._data = data
        self.parent = parent
        self.doc = doc

    @property
    def delta(self) -> list:
        return self._data["delta"]

    def insert(self, index: int, text: str, attributes: dict | None = None) -> None:
        self.doc._broadcast_changes(
            [
                {
                    "nodeID": self.parent.id,
                    "insertText": {
                        "index": index,
                        "text": text,
                        "attributes": attributes,
                    },
                }
            ]
        )

    def format(self, start: int, length: int, attributes: dict) -> None:
        self.doc._broadcast_changes(
            [
                {
                    "nodeID": self.parent.id,
                    "formatText": {
                        "from": start,
                        "length": length,
                        "attributes": attributes,
                    },
                }
            ]
        )

    def delete(self, index: int, length: int) -> None:
        self.doc._broadcast_changes(
            [
                {
                    "nodeID": self.parent.id,
                    "deleteText": {
                        "index": index,
                        "length": length,
                    },
                }
            ]
        )

    def to_json(self, **extra):
        return {"text": {"delta": self._data["delta"]}}


def str_slice(s: str, start: int, end: int | None = None) -> str:
    if end is None:
        return s[start:]

    return s[start:end]


def splice(source: list, start: int, count: int, item=None) -> list:
    removed = []
    for i in range(count):
        removed.append(source.pop(start))

    if item is not None:
        source.insert(start, item)

    return removed


class Document(EventEmitter):
    def __init__(
        self, schema: MeshSchema, broadcast_changes: Callable, json: dict | None = None
    ):
        super().__init__()

        self._schema = schema
        self._broadcast_changes = broadcast_changes

        if json is not None:
            self._root = Element(
                None,
                {"tagName": schema.root.tag_name, "attributes": {}, "children": []},
                self,
                schema.root,
            )

            for k, v in json[schema.root.tag_name].items():
                if self._root.schema.child_property_name == k:
                    for c in json[schema.root.tag_name][k]:
                        self._root.append_json(c)

                else:
                    self._root.schema.property(k)
                    self._root._data["attributes"][k] = v

        else:
            self._root = Element(
                None,
                {"tagName": schema.root.tag_name, "attributes": {}, "children": []},
                self,
                schema.root,
            )

    @property
    def schema(self):
        return self._schema

    @property
    def root(self) -> Element:
        return self._root

    def to_json(self):
        return self._root.to_json()

    def _createNode(self, parent: Element, data: dict) -> None:
        if "element" in data:
            tag_name = data["element"]["tagName"]
            element_type = self._schema.element(tag_name)

            element = Element(parent, data["element"], self, schema=element_type)
            if data["element"]["children"]:
                for child in data["element"]["children"]:
                    node = self._createNode(element, child)
                    element._data["children"].append(node)
                    element.emit("inserted", node)
                    self.emit("inserted", node)
            return element
        elif "text" in data:
            return Text(parent, data["text"], self)
        else:
            raise Exception("Unsupported " + json.dumps(data))

    def receive_changes(self, message: dict) -> None:
        nodeID = None
        if "target" in message:
            nodeID = message["target"]

        target: Element

        if "root" in message and message["root"]:
            target = self.root
        else:
            target = self.root.get_node_by_id(nodeID)

        # process element deltas
        retain = 0
        if "elements" in message:
            for delta in message["elements"]:
                if "retain" in delta and delta["retain"] is not None:
                    retain += delta["retain"]

                if "insert" in delta and delta["insert"] is not None:
                    for insert in delta["insert"]:
                        if "element" in insert and insert["element"] is not None:
                            node = self._createNode(target, insert)
                            splice(target._data["children"], retain, 0, node)
                            target.emit("inserted", node)
                            self.emit("inserted", node)
                            retain += 1
                        elif "text" in insert and insert["text"] is not None:
                            node = self._createNode(target, insert)
                            splice(target._data["children"], retain, 0, node)
                            target.emit("inserted", node)
                            self.emit("inserted", node)
                            retain += 1
                        else:
                            raise Exception("Unsupported element delta")

                elif "delete" in delta and delta["delete"] is not None:
                    removed = splice(target._data["children"], retain, delta["delete"])
                    for r in removed:
                        target.emit("deleted", r)
                        self.emit("deleted", r)
                    retain -= delta["delete"]

        # process text deltas
        if (
            "text" in message
            and message["text"] is not None
            and len(message["text"]) != 0
        ):
            if target.tag_name != "text":
                raise Exception("Node is not a text node: " + target.tag_name)

            textNode = target._data["children"][0]
            retain = 0
            i = 0
            offset = 0

            if "delta" not in textNode._data:
                raise (Exception("Text node is missing delta"))

            targetDelta: list = textNode._data["delta"]

            for delta in message["text"]:
                if "insert" in delta and delta["insert"] is not None:
                    if i == len(targetDelta):
                        attr = {}
                        if "attributes" in delta:
                            attr = delta["attributes"]

                        targetDelta.append(
                            {"insert": delta["insert"], "attributes": attr}
                        )

                        i += 1
                        offset += len(delta["insert"])
                        retain += len(delta["insert"])
                    else:
                        str_insert = targetDelta[i]["insert"]
                        targetDelta[i]["insert"] = (
                            str_slice(str_insert, 0, retain - offset)
                            + delta["insert"]
                            + str_slice(str_insert, retain - offset)
                        )
                        retain += len(delta["insert"])

                elif "delete" in delta and delta["delete"] is not None:
                    deleted = 0
                    while delta["delete"] > deleted:
                        remaining = delta["delete"] - deleted

                        # delete ends after item
                        if retain > offset:
                            # delete end
                            str_insert = targetDelta[i]["insert"]
                            start = str_slice(str_insert, 0, retain - offset)
                            end = str_slice(str_insert, retain - offset)

                            if remaining >= len(end):
                                targetDelta[i]["insert"] = start
                                deleted += len(end)
                                i += 1
                                offset += len(str_insert)
                            else:
                                targetDelta[i]["insert"] = start + str_slice(
                                    end, remaining
                                )
                                deleted += len(targetDelta[i]["insert"])

                            # TODO? increase retain?
                        elif delta["delete"] - deleted >= len(targetDelta[i]["insert"]):
                            deleted += len(targetDelta[i]["insert"])
                            offset += splice(targetDelta, i, 1)
                        else:
                            # delete ends inside item, delete front
                            str_insert = targetDelta[i]["insert"]
                            start = str_insert[0:remaining]
                            end = str_slice(str_insert, remaining)
                            targetDelta[i]["insert"] = end
                            deleted += len(start)
                elif "attributes" in delta and delta["attributes"] is not None:
                    formatted = 0
                    while delta["retain"] > formatted:
                        # format ends after item
                        remaining = delta["retain"] - formatted

                        if retain > offset:
                            # format end
                            str_insert = targetDelta[i]["insert"]
                            start = str_slice(str_insert, 0, retain - offset)
                            end = str_slice(str_insert, retain - offset)

                            if remaining >= len(end):
                                targetDelta[i]["insert"] = start
                                attributes = dict()
                                for k, v in targetDelta[i]["attributes"].items():
                                    attributes[k] = v

                                for k, v in delta["attributes"].items():
                                    attributes[k] = v

                                splice(
                                    targetDelta,
                                    i + 1,
                                    0,
                                    {"insert": end, "attributes": attributes},
                                )

                                formatted += len(end)
                                # move to next item
                                i += 1
                                i += 1
                                offset += len(str_insert)
                            else:
                                targetDelta[i]["insert"] = start

                                attributes = dict()
                                for k, v in targetDelta[i]["attributes"].items():
                                    attributes[k] = v

                                other_attributes = attributes.copy()
                                for k, v in delta["attributes"].items():
                                    attributes[k] = v

                                splice(
                                    targetDelta,
                                    i + 1,
                                    0,
                                    {
                                        "insert": str_slice(end, 0, remaining),
                                        "attributes": attributes,
                                    },
                                )
                                splice(
                                    targetDelta,
                                    i + 2,
                                    0,
                                    {
                                        "insert": str_slice(end, remaining),
                                        "attributes": other_attributes,
                                    },
                                )

                                formatted += remaining
                                i += 1
                                i += 1
                                i += 1
                                offset += len(start) + remaining

                        elif delta["retain"] - formatted >= len(
                            targetDelta[i]["insert"]
                        ):
                            formatted += len(targetDelta[i]["insert"])

                            # format whole item
                            for k, v in delta["attributes"].items():
                                targetDelta[i]["attributes"][k] = v

                            offset += len(targetDelta[i]["insert"])
                            i += 1
                        else:
                            # format ends inside item, format front
                            str_insert = targetDelta[i]["insert"]
                            start = str_slice(str_insert, 0, remaining)
                            end = str_slice(str_insert, remaining)
                            targetDelta[i]["insert"] = start

                            attributes = dict()
                            for k, v in targetDelta[i]["attributes"].items():
                                attributes[k] = v

                            targetDelta.append(
                                {"insert": end, "attributes": attributes}
                            )
                            for k, v in delta["attributes"].items():
                                targetDelta[i]["attributes"][k] = v

                            formatted += delta["retain"] - formatted
                    retain += delta["retain"]
                elif delta["retain"]:
                    if delta["retain"]:
                        retain += delta["retain"]

                    if "insert" in targetDelta[i]:
                        while retain > offset + len(targetDelta[i]["insert"]):
                            offset += len(targetDelta[i]["insert"])
                            i += 1

        for change in message["attributes"]["set"]:
            target._data["attributes"][change["name"]] = change["value"]

            target.emit("updated", target, change["name"])
            self.emit("updated", target, change["name"])

        for name in message["attributes"]["delete"]:
            target._data["attributes"].pop(name)
            target.emit("updated", target, name)
            self.emit("updated", target, name)

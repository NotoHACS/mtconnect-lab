from datetime import datetime, timezone
from typing import List, Dict, Any, Optional
import lxml.etree as etree


def parse_mtconnect_current(xml_text: str, machine_id: str) -> List[Dict[str, Any]]:
    """Parse a /current or /sample MTConnect XML document into flat data-item rows."""
    try:
        root = etree.fromstring(xml_text.encode("utf-8"))
    except etree.XMLSyntaxError as e:
        raise ValueError(f"Invalid XML: {e}")

    def local_name(tag: str) -> str:
        return tag.split("}")[-1] if "}" in tag else tag

    def text_of(el) -> Optional[str]:
        return "".join(el.itertext()).strip() or None

    results: List[Dict[str, Any]] = []
    doc_timestamp = None
    header = root.find(".//{*}Header")
    if header is not None:
        doc_timestamp = header.get("creationTime") or header.get("lastSequence")

    # Iterate all data-item-bearing elements: Samples, Events, Conditions.
    # Use local-name matching so 1.3/1.4 namespaces don't matter.
    for parent in root.iter():
        parent_name = local_name(parent.tag)
        if parent_name not in ("Samples", "Events", "Conditions"):
            continue
        category = parent_name[:-1].upper()  # SAMPLE, EVENT, CONDITION
        for item in parent:
            tag_name = local_name(item.tag)
            # Conditions contain child Warning/Fault/etc, flatten those too
            if category == "CONDITION":
                for cond in item:
                    cond_name = local_name(cond.tag)
                    results.append({
                        "machine_id": machine_id,
                        "data_item_id": item.get("dataItemId") or item.get("id"),
                        "category": category,
                        "item_type": item.get("type") or cond_name,
                        "sub_type": item.get("subType"),
                        "units": item.get("units"),
                        "value": cond.get("nativeCode") or text_of(cond) or cond_name,
                        "sequence": item.get("sequence"),
                        "timestamp": item.get("timestamp") or doc_timestamp,
                    })
                continue

            # Okuma e:Variables: each child Variable becomes its own pseudo-item.
            if tag_name == "Variables" and len(item) > 0:
                for var in item:
                    var_name = local_name(var.tag)
                    if var_name != "Variable":
                        continue
                    name_attr = var.get("name") or var.get("Name")
                    type_attr = var.get("type") or var.get("Type") or "COMMON"
                    if name_attr:
                        # Match the shop convention: COMMON vars become VC{num}
                        prefix = {"COMMON": "VC", "MACRO": "M", "SYSTEM": "S"}.get(type_attr, type_attr)
                        pseudo_id = f"{prefix}{name_attr}"  # e.g. VC40
                        results.append({
                            "machine_id": machine_id,
                            "data_item_id": pseudo_id,
                            "category": category,
                            "item_type": "Variable",
                            "sub_type": type_attr,
                            "units": item.get("units"),
                            "value": text_of(var),
                            "sequence": item.get("sequence"),
                            "timestamp": item.get("timestamp") or doc_timestamp,
                        })

            value = text_of(item)
            # If value is empty but there are children (e.g. Okuma e:Variables), serialize children.
            if not value and len(item) > 0:
                value = etree.tostring(item, encoding="unicode", method="text").strip()

            # Okuma flat common-variable string: "1:7 2:2 3:2 ..."
            if tag_name == "Variables" and value:
                for token in value.split():
                    if ":" not in token:
                        continue
                    num, val = token.split(":", 1)
                    if num.isdigit():
                        results.append({
                            "machine_id": machine_id,
                            "data_item_id": f"VC{num}",
                            "category": category,
                            "item_type": "Variable",
                            "sub_type": "COMMON",
                            "units": item.get("units"),
                            "value": val,
                            "sequence": item.get("sequence"),
                            "timestamp": item.get("timestamp") or doc_timestamp,
                        })

            results.append({
                "machine_id": machine_id,
                "data_item_id": item.get("dataItemId") or item.get("id"),
                "category": category,
                "item_type": item.get("type") or tag_name,
                "sub_type": item.get("subType"),
                "units": item.get("units"),
                "value": value,
                "sequence": item.get("sequence"),
                "timestamp": item.get("timestamp") or doc_timestamp,
            })

    return results

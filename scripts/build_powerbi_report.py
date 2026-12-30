"""Deterministically generate the 3-page Logistics Control Tower PBIR report & custom theme.

Design Identity: "Maritime Industrial Cockpit" (Dark Mode)
  - Canvas: Deep Obsidian `#090F1E`, Wallpaper `#050914`, Cards `#111B2E` with `#1E2D4A` border
  - Header: `#060B17` command bar + 2px `#06B6D4` cyan divider + 3 nav tabs + Reset Filters (`ClearAllSlicers`)
  - Signatures: Left-accent status KPI cards + contextual Reference Labels,
                90% SLA Target reference line with breach shading,
                In-cell Data Bars + Status Icons + field-driven colors.

Usage:
    .\\.venv\\Scripts\\python.exe scripts/build_powerbi_report.py
    powerbi-report-author validate "powerbi/LogisticsControlTower.Report" --pretty
"""
from __future__ import annotations

import json
import shutil
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
REPORT_DIR = ROOT / "powerbi" / "LogisticsControlTower.Report"
DEF_DIR = REPORT_DIR / "definition"
PAGES_DIR = DEF_DIR / "pages"
REG_RES_DIR = REPORT_DIR / "StaticResources" / "RegisteredResources"

# Preserve pinned $schema versions from scaffolded shell
PAGE_SCHEMA = "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/page/2.1.0/schema.json"
PAGES_SCHEMA = "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/pagesMetadata/1.1.0/schema.json"
REPORT_SCHEMA = "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/report/3.3.0/schema.json"
VISUAL_SCHEMA = "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/visualContainer/2.9.0/schema.json"

# Rotated GUID suffix for cache-busting per powerbi-report-cli theming.md
THEME_FILENAME = "LogisticsControlTowerTheme-b94f2d18.json"

PAGE_EXEC = "4e58cf452e4742edb19d"
PAGE_CARRIER = "c2a9f4b1d8e34a6b9012"
PAGE_LIVE = "f7b1e3d5a9c248d1e456"

# Maritime Industrial Cockpit Palette (Dark Mode, High Contrast)
OBSIDIAN = "#090F1E"
WALLPAPER = "#050914"
HEADER_BG = "#060B17"
SURFACE = "#111B2E"
SURFACE_ALT = "#162238"
SURFACE_HEADER = "#0F1E3A"
SURFACE_TOTAL = "#0D2440"
PLOT_BG = "#0C1527"
BORDER = "#1E2D4A"
BORDER_SUBTLE = "#263859"
TEXT_PRIMARY = "#F8FAFC"
TEXT_BODY = "#E2E8F0"
TEXT_MUTED = "#94A3B8"
TEXT_DIM = "#64748B"

CYAN = "#22D3EE"
CYAN_ACCENT = "#06B6D4"
SKY = "#38BDF8"
BLUE = "#0EA5E9"
BLUE_MID = "#60A5FA"
EMERALD = "#10B981"
AMBER = "#F59E0B"
YELLOW = "#FBBF24"
ORANGE = "#FB923C"
CRIMSON = "#EF4444"
VIOLET = "#A78BFA"
PURPLE = "#C084FC"
NAV_INACTIVE = "#13213B"


# ---------------------------------------------------------------------------
# Expression helpers (PBIR Literal & Data-Bound encoding)
# ---------------------------------------------------------------------------
def lit_str(val: str) -> dict[str, Any]:
    escaped = val.replace("'", "''")
    return {"expr": {"Literal": {"Value": f"'{escaped}'"}}}


def lit_bool(val: bool) -> dict[str, Any]:
    return {"expr": {"Literal": {"Value": "true" if val else "false"}}}


def lit_num(val: int | float) -> dict[str, Any]:
    return {"expr": {"Literal": {"Value": f"{val}D"}}}


def lit_int(val: int) -> dict[str, Any]:
    return {"expr": {"Literal": {"Value": f"{val}L"}}}


def solid_color(hex_color: str) -> dict[str, Any]:
    return {"solid": {"color": lit_str(hex_color)}}


def col_field(entity: str, prop: str) -> dict[str, Any]:
    return {
        "Column": {
            "Expression": {"SourceRef": {"Entity": entity}},
            "Property": prop,
        }
    }


def meas_field(entity: str, prop: str) -> dict[str, Any]:
    return {
        "Measure": {
            "Expression": {"SourceRef": {"Entity": entity}},
            "Property": prop,
        }
    }


def col_proj(entity: str, prop: str, display: str | None = None) -> dict[str, Any]:
    p: dict[str, Any] = {
        "field": col_field(entity, prop),
        "queryRef": f"{entity}.{prop}",
        "nativeQueryRef": prop,
    }
    if display:
        p["displayName"] = display
    return p


def meas_proj(entity: str, prop: str, display: str | None = None) -> dict[str, Any]:
    p: dict[str, Any] = {
        "field": meas_field(entity, prop),
        "queryRef": f"{entity}.{prop}",
        "nativeQueryRef": prop,
    }
    if display:
        p["displayName"] = display
    return p


def agg_field(entity: str, prop: str, func: int = 1) -> dict[str, Any]:
    # 0=Sum, 1=Avg, 2=Count, 3=Min, 4=Max, 5=CountNonNull
    return {
        "Aggregation": {
            "Expression": col_field(entity, prop),
            "Function": func,
        }
    }


def vco_card_chrome(title_text: str | None = None, subtitle_text: str | None = None, pad: int = 8) -> dict[str, Any]:
    vco: dict[str, Any] = {
        "background": [{"properties": {"show": lit_bool(True), "color": solid_color(SURFACE), "transparency": lit_num(0)}}],
        "border": [{"properties": {"show": lit_bool(True), "color": solid_color(BORDER), "radius": lit_num(10), "width": lit_num(1)}}],
        "dropShadow": [{"properties": {"show": lit_bool(True), "color": solid_color("#000000"), "transparency": lit_num(65), "position": lit_str("Outer")}}],
        "padding": [{
            "properties": {
                "top": lit_num(pad),
                "bottom": lit_num(pad),
                "left": lit_num(pad),
                "right": lit_num(pad),
            }
        }],
    }
    if title_text:
        vco["title"] = [{
            "properties": {
                "show": lit_bool(True),
                "text": lit_str(title_text),
                "fontFamily": lit_str("Segoe UI Semibold"),
                "fontSize": lit_num(10.5),
                "fontColor": solid_color(TEXT_PRIMARY),
                "alignment": lit_str("left"),
            }
        }]
    else:
        vco["title"] = [{"properties": {"show": lit_bool(False)}}]
    if subtitle_text:
        vco["subTitle"] = [{
            "properties": {
                "show": lit_bool(True),
                "text": lit_str(subtitle_text),
                "fontFamily": lit_str("Segoe UI"),
                "fontSize": lit_num(8),
                "fontColor": solid_color(TEXT_MUTED),
                "alignment": lit_str("left"),
            }
        }]
    else:
        vco["subTitle"] = [{"properties": {"show": lit_bool(False)}}]
    return vco


def base_visual(
    name: str,
    x: int,
    y: int,
    w: int,
    h: int,
    z: int,
    visual_type: str,
    query_state: dict[str, Any] | None = None,
    objects: dict[str, Any] | None = None,
    vcos: dict[str, Any] | None = None,
    sort_def: dict[str, Any] | None = None,
    how_created: str | None = None,
) -> dict[str, Any]:
    vis: dict[str, Any] = {
        "visualType": visual_type,
        "drillFilterOtherVisuals": True,
    }
    if query_state is not None:
        q: dict[str, Any] = {"queryState": query_state}
        if sort_def:
            q["sortDefinition"] = sort_def
        vis["query"] = q
    if objects:
        vis["objects"] = objects
    if vcos:
        vis["visualContainerObjects"] = vcos

    out: dict[str, Any] = {
        "$schema": VISUAL_SCHEMA,
        "name": name,
        "position": {"x": x, "y": y, "z": z, "height": h, "width": w, "tabOrder": z},
        "visual": vis,
    }
    if how_created:
        out["howCreated"] = how_created
    return out


# ---------------------------------------------------------------------------
# Visual builders
# ---------------------------------------------------------------------------
def make_rect_shape(name: str, x: int, y: int, w: int, h: int, z: int, fill_hex: str) -> dict[str, Any]:
    return base_visual(
        name=name, x=x, y=y, w=w, h=h, z=z,
        visual_type="shape",
        objects={
            "shape": [{"properties": {"tileShape": lit_str("rectangle")}}],
            "fill": [
                {"properties": {"show": lit_bool(True)}},
                {"properties": {"fillColor": solid_color(fill_hex)}, "selector": {"id": "default"}},
            ],
            "outline": [{"properties": {"show": lit_bool(False)}}],
        },
        vcos={
            "background": [{"properties": {"show": lit_bool(False)}}],
            "border": [{"properties": {"show": lit_bool(False)}}],
            "dropShadow": [{"properties": {"show": lit_bool(False)}}],
            "title": [{"properties": {"show": lit_bool(False)}}],
            "visualHeader": [{"properties": {"show": lit_bool(False)}}],
        },
    )


def make_textbox(
    name: str, x: int, y: int, w: int, h: int, z: int,
    lines: list[tuple[str, str, int, bool]],
    h_align: str = "left",
) -> dict[str, Any]:
    paragraphs = []
    for text, color, size_pt, bold in lines:
        paragraphs.append({
            "textRuns": [{
                "value": text,
                "textStyle": {
                    "fontFamily": "Segoe UI Semibold" if bold else "Segoe UI",
                    "fontSize": f"{size_pt}pt",
                    "fontWeight": "bold" if bold else "normal",
                    "color": color,
                },
            }],
            "horizontalTextAlignment": h_align,
        })
    return base_visual(
        name=name, x=x, y=y, w=w, h=h, z=z,
        visual_type="textbox",
        objects={"general": [{"properties": {"paragraphs": paragraphs}}]},
        vcos={
            "background": [{"properties": {"show": lit_bool(False)}}],
            "border": [{"properties": {"show": lit_bool(False)}}],
            "dropShadow": [{"properties": {"show": lit_bool(False)}}],
            "title": [{"properties": {"show": lit_bool(False)}}],
            "visualHeader": [{"properties": {"show": lit_bool(False)}}],
            "padding": [{"properties": {"top": lit_num(0), "bottom": lit_num(0), "left": lit_num(0), "right": lit_num(0)}}],
        },
    )


def make_nav_button(
    name: str, x: int, y: int, w: int, z: int,
    label: str, target_page_id: str, is_active: bool,
) -> dict[str, Any]:
    fill_hex = CYAN_ACCENT if is_active else NAV_INACTIVE
    txt_hex = "#06101F" if is_active else TEXT_BODY
    border_hex = "#67E8F9" if is_active else BORDER_SUBTLE
    return base_visual(
        name=name, x=x, y=y, w=w, h=40, z=z,
        visual_type="actionButton",
        objects={
            "text": [
                {"properties": {"show": lit_bool(True)}},
                {
                    "properties": {
                        "text": lit_str(label),
                        "fontFamily": lit_str("Segoe UI Semibold"),
                        "fontSize": lit_num(9.5),
                        "fontColor": solid_color(txt_hex),
                        "horizontalAlignment": lit_str("center"),
                    },
                    "selector": {"id": "default"},
                },
            ],
            "icon": [
                {"properties": {"show": lit_bool(False)}},
                {"properties": {"placement": lit_str("left")}, "selector": {"id": "default"}},
            ],
            "fill": [
                {"properties": {"show": lit_bool(True)}},
                {"properties": {"fillColor": solid_color(fill_hex), "transparency": lit_num(0)}, "selector": {"id": "default"}},
            ],
            "outline": [
                {"properties": {"show": lit_bool(True)}},
                {"properties": {"lineColor": solid_color(border_hex), "weight": lit_num(1)}, "selector": {"id": "default"}},
            ],
            "shape": [
                {"properties": {"tileShape": lit_str("rectangleRounded"), "roundEdge": lit_num(8)}},
                {"properties": {"tileShape": lit_str("rectangleRounded")}, "selector": {"id": "default"}},
            ],
        },
        vcos={
            "background": [{"properties": {"show": lit_bool(False)}}],
            "border": [{"properties": {"show": lit_bool(False)}}],
            "dropShadow": [{"properties": {"show": lit_bool(False)}}],
            "visualHeader": [{"properties": {"show": lit_bool(False)}}],
            "visualLink": [{
                "properties": {
                    "show": lit_bool(True),
                    "type": lit_str("PageNavigation"),
                    "navigationSection": lit_str(target_page_id),
                    "tooltip": lit_str(f"Go to {label}"),
                }
            }],
        },
        how_created="InsertVisualButton",
    )


def make_reset_button(name: str, x: int, y: int, w: int, z: int) -> dict[str, Any]:
    # Width 116 >= text measure recommendedButtonWidthPx (110)
    return base_visual(
        name=name, x=x, y=y, w=w, h=40, z=z,
        visual_type="actionButton",
        objects={
            "text": [
                {"properties": {"show": lit_bool(True)}},
                {
                    "properties": {
                        "text": lit_str("Reset Filters"),
                        "fontFamily": lit_str("Segoe UI Semibold"),
                        "fontSize": lit_num(9.5),
                        "fontColor": solid_color(CYAN),
                        "horizontalAlignment": lit_str("center"),
                    },
                    "selector": {"id": "default"},
                },
            ],
            "icon": [
                {"properties": {"show": lit_bool(False)}},
                {"properties": {"placement": lit_str("left")}, "selector": {"id": "default"}},
            ],
            "fill": [
                {"properties": {"show": lit_bool(True)}},
                {"properties": {"fillColor": solid_color("#0B172C"), "transparency": lit_num(0)}, "selector": {"id": "default"}},
            ],
            "outline": [
                {"properties": {"show": lit_bool(True)}},
                {"properties": {"lineColor": solid_color(CYAN_ACCENT), "weight": lit_num(1)}, "selector": {"id": "default"}},
            ],
            "shape": [
                {"properties": {"tileShape": lit_str("rectangleRounded"), "roundEdge": lit_num(8)}},
                {"properties": {"tileShape": lit_str("rectangleRounded")}, "selector": {"id": "default"}},
            ],
        },
        vcos={
            "background": [{"properties": {"show": lit_bool(False)}}],
            "border": [{"properties": {"show": lit_bool(False)}}],
            "dropShadow": [{"properties": {"show": lit_bool(False)}}],
            "visualHeader": [{"properties": {"show": lit_bool(False)}}],
            "visualLink": [{
                "properties": {
                    "show": lit_bool(True),
                    "type": lit_str("ClearAllSlicers"),
                    "tooltip": lit_str("Clear all active slicers on this page"),
                }
            }],
        },
        how_created="InsertVisualButton",
    )


def make_slicer(
    name: str, x: int, y: int, w: int, z: int,
    entity: str, prop: str, header_label: str,
) -> dict[str, Any]:
    # h=76 with padding=6/6/8/8 cleanly clears header + selector on dark surface
    return base_visual(
        name=name, x=x, y=y, w=w, h=76, z=z,
        visual_type="slicer",
        query_state={"Values": {"projections": [col_proj(entity, prop)]}},
        objects={
            "data": [{"properties": {"mode": lit_str("Dropdown")}}],
            "header": [{
                "properties": {
                    "show": lit_bool(True),
                    "text": lit_str(header_label),
                    "fontFamily": lit_str("Segoe UI Semibold"),
                    "textSize": lit_num(8.5),
                    "fontColor": solid_color(TEXT_MUTED),
                    "background": solid_color(SURFACE),
                }
            }],
            "items": [{
                "properties": {
                    "fontFamily": lit_str("Segoe UI"),
                    "textSize": lit_num(9.5),
                    "fontColor": solid_color(TEXT_PRIMARY),
                    "background": solid_color(SURFACE_ALT),
                }
            }],
        },
        vcos={
            "background": [{"properties": {"show": lit_bool(True), "color": solid_color(SURFACE), "transparency": lit_num(0)}}],
            "border": [{"properties": {"show": lit_bool(True), "color": solid_color(BORDER), "radius": lit_num(8), "width": lit_num(1)}}],
            "dropShadow": [{"properties": {"show": lit_bool(False)}}],
            "title": [{"properties": {"show": lit_bool(False)}}],
            "visualHeader": [{"properties": {"show": lit_bool(False)}}],
            "padding": [{"properties": {"top": lit_num(6), "bottom": lit_num(6), "left": lit_num(8), "right": lit_num(8)}}],
        },
    )


def make_kpi_card(
    name: str, x: int, y: int, w: int, h: int, z: int,
    measure_name: str, display_label: str, accent_hex: str,
    val_size: int = 20, val_hex: str = TEXT_PRIMARY,
    ref_measure: str | None = None,
    ref_color: str = TEXT_MUTED,
) -> list[dict[str, Any]]:
    # Uniform top alignment across all 5 cards in the KPI row so baselines match
    objects: dict[str, Any] = {
        "value": [{
            "properties": {
                "fontSize": lit_num(val_size),
                "fontFamily": lit_str("Segoe UI Bold"),
                "fontColor": solid_color(val_hex),
            },
            "selector": {"id": "default"},
        }],
        "label": [{
            "properties": {
                "show": lit_bool(True),
                "text": lit_str(display_label),
                "fontSize": lit_num(9),
                "fontFamily": lit_str("Segoe UI Semibold"),
                "fontColor": solid_color(TEXT_MUTED),
            },
            "selector": {"id": "default"},
        }],
        "accentBar": [{
            "properties": {
                "show": lit_bool(True),
                "position": lit_str("Left"),
                "color": solid_color(accent_hex),
                "width": lit_num(4),
            },
            "selector": {"id": "default"},
        }],
        "fillCustom": [{
            "properties": {
                "show": lit_bool(True),
                "fillColor": solid_color(SURFACE),
                "transparency": lit_num(0),
            },
            "selector": {"id": "default"},
        }],
        "outline": [{
            "properties": {
                "show": lit_bool(True),
                "lineColor": solid_color(BORDER),
                "weight": lit_num(1),
            },
            "selector": {"id": "default"},
        }],
        "padding": [{
            "properties": {
                "paddingIndividual": lit_bool(True),
                "topMargin": lit_int(6),
                "bottomMargin": lit_int(26),
                "leftMargin": lit_int(12),
                "rightMargin": lit_int(8),
            },
            "selector": {"id": "default"},
        }],
        "layout": [{
            "properties": {
                "alignment": lit_str("top"),
                "topOuterMargin": lit_int(0),
                "bottomOuterMargin": lit_int(0),
                "leftOuterMargin": lit_int(0),
                "rightOuterMargin": lit_int(0),
                "paddingUniform": lit_int(0),
            },
            "selector": {"id": "default"},
        }],
    }

    main_card = base_visual(
        name=name, x=x, y=y, w=w, h=h, z=z,
        visual_type="cardVisual",
        query_state={"Data": {"projections": [meas_proj("Key Metrics", measure_name, display=display_label)]}},
        objects=objects,
        vcos={
            "background": [{"properties": {"show": lit_bool(False)}}],
            "border": [{"properties": {"show": lit_bool(False)}}],
            "dropShadow": [{"properties": {"show": lit_bool(True), "color": solid_color("#000000"), "transparency": lit_num(65), "position": lit_str("Outer")}}],
            "title": [{"properties": {"show": lit_bool(False)}}],
            "visualHeader": [{"properties": {"show": lit_bool(False)}}],
            "padding": [{
                "properties": {"top": lit_num(0), "bottom": lit_num(0), "left": lit_num(0), "right": lit_num(0)},
                "selector": {"id": "default"},
            }],
            "spacing": [{
                "properties": {"customizeSpacing": lit_bool(True), "verticalSpacing": lit_num(2)},
                "selector": {"id": "default"},
            }],
        },
    )

    if not ref_measure:
        return [main_card]

    # Transparent, borderless value-only cardVisual micro-label tucked into bottom shelf
    # Avoids broken cardVisual referenceLabel `--` placeholder & harsh default divider line.
    sub_card = base_visual(
        name=f"{name[:13]}s{name[14:]}",
        x=x + 12, y=y + 62, w=w - 20, h=24, z=z + 60,
        visual_type="cardVisual",
        query_state={"Data": {"projections": [meas_proj("Key Metrics", ref_measure)]}},
        objects={
            "value": [{
                "properties": {
                    "fontSize": lit_num(8.5),
                    "fontFamily": lit_str("Segoe UI Semibold"),
                    "fontColor": solid_color(ref_color),
                },
                "selector": {"id": "default"},
            }],
            "label": [{"properties": {"show": lit_bool(False)}, "selector": {"id": "default"}}],
            "accentBar": [{"properties": {"show": lit_bool(False)}, "selector": {"id": "default"}}],
            "fillCustom": [{"properties": {"show": lit_bool(False)}, "selector": {"id": "default"}}],
            "outline": [{"properties": {"show": lit_bool(False)}, "selector": {"id": "default"}}],
            "padding": [{
                "properties": {"paddingIndividual": lit_bool(False), "paddingUniform": lit_int(0)},
                "selector": {"id": "default"},
            }],
            "layout": [{
                "properties": {
                    "alignment": lit_str("middle"),
                    "topOuterMargin": lit_int(0),
                    "bottomOuterMargin": lit_int(0),
                    "leftOuterMargin": lit_int(0),
                    "rightOuterMargin": lit_int(0),
                    "paddingUniform": lit_int(0),
                },
                "selector": {"id": "default"},
            }],
        },
        vcos={
            "background": [{"properties": {"show": lit_bool(False)}}],
            "border": [{"properties": {"show": lit_bool(False)}}],
            "dropShadow": [{"properties": {"show": lit_bool(False)}}],
            "title": [{"properties": {"show": lit_bool(False)}}],
            "visualHeader": [{"properties": {"show": lit_bool(False)}}],
            "padding": [{
                "properties": {"top": lit_num(0), "bottom": lit_num(0), "left": lit_num(0), "right": lit_num(0)},
                "selector": {"id": "default"},
            }],
        },
    )
    return [main_card, sub_card]


def make_combo_chart(
    name: str, x: int, y: int, w: int, h: int, z: int,
    title: str, subtitle: str,
    cat_entity: str, cat_prop: str,
    col_measure: str, col_color: str,
    line_measure: str, line_color: str,
) -> dict[str, Any]:
    return base_visual(
        name=name, x=x, y=y, w=w, h=h, z=z,
        visual_type="lineClusteredColumnComboChart",
        query_state={
            "Category": {"projections": [col_proj(cat_entity, cat_prop)]},
            "Y": {"projections": [meas_proj("Key Metrics", col_measure)]},
            "Y2": {"projections": [meas_proj("Key Metrics", line_measure)]},
        },
        objects={
            "dataPoint": [
                {"properties": {"fill": solid_color(col_color)}, "selector": {"metadata": f"Key Metrics.{col_measure}"}},
                {"properties": {"fill": solid_color(line_color)}, "selector": {"metadata": f"Key Metrics.{line_measure}"}},
            ],
            "legend": [{"properties": {"show": lit_bool(True), "position": lit_str("Top"), "labelColor": solid_color(TEXT_BODY), "fontSize": lit_num(8.5)}}],
            "categoryAxis": [{"properties": {"showAxisTitle": lit_bool(False), "fontSize": lit_num(8.5), "labelColor": solid_color(TEXT_MUTED)}}],
            "valueAxis": [{
                "properties": {
                    "showAxisTitle": lit_bool(False),
                    "fontSize": lit_num(8.5),
                    "labelColor": solid_color(TEXT_MUTED),
                    "gridlineShow": lit_bool(True),
                    "gridlineColor": solid_color(BORDER),
                    "gridlineStyle": lit_str("dotted"),
                    "secShow": lit_bool(True),
                    "secShowAxisTitle": lit_bool(False),
                    "secFontSize": lit_num(8.5),
                    "secLabelColor": solid_color(line_color),
                    "secStart": lit_num(0.80),
                    "secEnd": lit_num(1.00),
                }
            }],
            "labels": [
                {"properties": {"show": lit_bool(True), "fontSize": lit_num(8), "color": solid_color(TEXT_PRIMARY)}},
                {
                    "properties": {
                        "labelDisplayUnits": lit_num(1),
                        "labelPrecision": lit_int(0),
                    },
                    "selector": {"metadata": f"Key Metrics.{col_measure}"},
                },
            ],
            "lineStyles": [{
                "properties": {
                    "strokeWidth": lit_num(3),
                    "showMarker": lit_bool(True),
                    "markerSize": lit_num(6),
                }
            }],
        },
        vcos=vco_card_chrome(title, subtitle),
        sort_def={"sort": [{"field": col_field(cat_entity, cat_prop), "direction": "Ascending"}], "isDefaultSort": False},
    )


def make_bar_chart(
    name: str, x: int, y: int, w: int, h: int, z: int,
    title: str, subtitle: str | None,
    cat_entity: str, cat_prop: str,
    measures: list[tuple[str, str, str | None]],
    sort_by_first_measure_desc: bool = True,
    sort_by_cat_asc: bool = False,
    data_point_override: list[dict[str, Any]] | None = None,
    stacked: bool = False,
    show_labels: bool = True,
    show_totals: bool = False,
    label_display_units: float | None = None,
    label_precision: int | None = None,
    label_position: str | None = None,
    label_font_size: float = 8.5,
    value_axis_end: float | None = None,
    value_axis_precision: int | None = None,
    preferred_category_width: float | None = None,
    inner_padding: int | None = None,
    card_pad: int = 8,
) -> dict[str, Any]:
    y_projs = [meas_proj("Key Metrics", m, disp) for m, _, disp in measures]
    if data_point_override is not None:
        data_points = data_point_override
        show_legend = len(measures) > 1
    elif len(measures) == 1:
        data_points = [{"properties": {"defaultColor": solid_color(measures[0][1])}}]
        show_legend = False
    else:
        data_points = [
            {"properties": {"fill": solid_color(color)}, "selector": {"metadata": f"Key Metrics.{m}"}}
            for m, color, _ in measures
        ]
        show_legend = True

    sort_def = None
    if sort_by_cat_asc:
        sort_def = {"sort": [{"field": col_field(cat_entity, cat_prop), "direction": "Ascending"}], "isDefaultSort": False}
    elif sort_by_first_measure_desc:
        sort_def = {"sort": [{"field": meas_field("Key Metrics", measures[0][0]), "direction": "Descending"}], "isDefaultSort": False}

    val_axis_props: dict[str, Any] = {
        "showAxisTitle": lit_bool(False),
        "fontSize": lit_num(8.5),
        "labelColor": solid_color(TEXT_MUTED),
        "gridlineShow": lit_bool(True),
        "gridlineColor": solid_color(BORDER),
        "gridlineStyle": lit_str("dotted"),
    }
    if value_axis_end is not None:
        val_axis_props["start"] = lit_num(0)
        val_axis_props["end"] = lit_num(value_axis_end)
    if value_axis_precision is not None:
        val_axis_props["labelPrecision"] = lit_int(value_axis_precision)
    if label_display_units is not None:
        val_axis_props["labelDisplayUnits"] = lit_num(label_display_units)

    label_props: dict[str, Any] = {
        "show": lit_bool(show_labels),
        "fontSize": lit_num(label_font_size),
        "color": solid_color(TEXT_PRIMARY),
    }
    if label_display_units is not None:
        label_props["labelDisplayUnits"] = lit_num(label_display_units)
    if label_precision is not None:
        label_props["labelPrecision"] = lit_int(label_precision)
    if label_position is not None:
        label_props["labelPosition"] = lit_str(label_position)

    cat_axis_props: dict[str, Any] = {
        "showAxisTitle": lit_bool(False),
        "fontSize": lit_num(9),
        "labelColor": solid_color(TEXT_BODY),
    }
    if preferred_category_width is not None:
        cat_axis_props["preferredCategoryWidth"] = lit_num(preferred_category_width)
    if inner_padding is not None:
        cat_axis_props["innerPadding"] = lit_int(inner_padding)

    objects: dict[str, Any] = {
        "dataPoint": data_points,
        "legend": [{"properties": {"show": lit_bool(show_legend), "position": lit_str("Top"), "labelColor": solid_color(TEXT_BODY), "fontSize": lit_num(8)}}],
        "categoryAxis": [{"properties": cat_axis_props}],
        "valueAxis": [{"properties": val_axis_props}],
        "labels": [{"properties": label_props}],
    }
    if stacked and show_totals:
        objects["totals"] = [{
            "properties": {
                "show": lit_bool(True),
                "fontSize": lit_num(8.5),
                "color": solid_color(TEXT_PRIMARY),
            }
        }]

    return base_visual(
        name=name, x=x, y=y, w=w, h=h, z=z,
        visual_type="barChart" if stacked else "clusteredBarChart",
        query_state={
            "Category": {"projections": [col_proj(cat_entity, cat_prop)]},
            "Y": {"projections": y_projs},
        },
        objects=objects,
        vcos=vco_card_chrome(title, subtitle, pad=card_pad),
        sort_def=sort_def,
    )


def make_line_chart_sla(
    name: str, x: int, y: int, w: int, h: int, z: int,
    title: str, subtitle: str,
    cat_entity: str, cat_prop: str,
    series_entity: str, series_prop: str,
    measure_name: str,
) -> dict[str, Any]:
    return base_visual(
        name=name, x=x, y=y, w=w, h=h, z=z,
        visual_type="lineChart",
        query_state={
            "Category": {"projections": [col_proj(cat_entity, cat_prop)]},
            "Series": {"projections": [col_proj(series_entity, series_prop)]},
            "Y": {"projections": [meas_proj("Key Metrics", measure_name)]},
        },
        objects={
            "legend": [{"properties": {"show": lit_bool(True), "position": lit_str("Top"), "labelColor": solid_color(TEXT_BODY), "fontSize": lit_num(8.5)}}],
            "categoryAxis": [{"properties": {"showAxisTitle": lit_bool(False), "fontSize": lit_num(8.5), "labelColor": solid_color(TEXT_MUTED)}}],
            "valueAxis": [{
                "properties": {
                    "showAxisTitle": lit_bool(False),
                    "fontSize": lit_num(8.5),
                    "labelColor": solid_color(TEXT_MUTED),
                    "start": lit_num(0.78),
                    "end": lit_num(1.00),
                    "gridlineShow": lit_bool(True),
                    "gridlineColor": solid_color(BORDER),
                    "gridlineStyle": lit_str("dotted"),
                }
            }],
            "lineStyles": [{
                "properties": {
                    "strokeWidth": lit_num(2.5),
                    "showMarker": lit_bool(True),
                    "markerSize": lit_num(5),
                }
            }],
            "y1AxisReferenceLine": [{
                "properties": {
                    "show": lit_bool(True),
                    "displayName": lit_str("90% SLA Target"),
                    "value": lit_num(0.90),
                    "position": lit_str("back"),
                    "style": lit_str("dashed"),
                    "width": lit_num(2),
                    "lineColor": solid_color(AMBER),
                    "transparency": lit_num(0),
                    "dataLabelShow": lit_bool(True),
                    "dataLabelText": lit_str("Name"),
                    "dataLabelColor": solid_color(AMBER),
                    "dataLabelHorizontalPosition": lit_str("right"),
                    "dataLabelVerticalPosition": lit_str("under"),
                    "shadeShow": lit_bool(True),
                    "shadeRegion": lit_str("before"),
                    "shadeColor": solid_color(CRIMSON),
                    "shadeTransparency": lit_num(82),
                },
                "selector": {"id": "0"},
            }],
        },
        vcos=vco_card_chrome(title, subtitle),
        sort_def={"sort": [{"field": col_field(cat_entity, cat_prop), "direction": "Ascending"}], "isDefaultSort": False},
    )


def make_scatter_egypt_map(name: str, x: int, y: int, w: int, h: int, z: int) -> dict[str, Any]:
    return base_visual(
        name=name, x=x, y=y, w=w, h=h, z=z,
        visual_type="scatterChart",
        query_state={
            "Category": {"projections": [col_proj("Live Exceptions", "Shipment ID")]},
            "Series": {"projections": [col_proj("Live Exceptions", "Exception Type")]},
            "X": {"projections": [{
                "field": agg_field("Live Exceptions", "Current Longitude", 1),
                "queryRef": "Avg(Live Exceptions.Current Longitude)",
                "nativeQueryRef": "Average of Current Longitude",
                "displayName": "Longitude (°E)",
            }]},
            "Y": {"projections": [{
                "field": agg_field("Live Exceptions", "Current Latitude", 1),
                "queryRef": "Avg(Live Exceptions.Current Latitude)",
                "nativeQueryRef": "Average of Current Latitude",
                "displayName": "Latitude (°N)",
            }]},
            "Size": {"projections": [{
                "field": agg_field("Live Exceptions", "Delay Risk Score", 1),
                "queryRef": "Avg(Live Exceptions.Delay Risk Score)",
                "nativeQueryRef": "Average of Delay Risk Score",
                "displayName": "Delay Risk Score",
            }]},
        },
        objects={
            "legend": [{"properties": {"show": lit_bool(True), "position": lit_str("Top"), "labelColor": solid_color(TEXT_BODY), "fontSize": lit_num(8)}}],
            "categoryAxis": [{
                "properties": {
                    "showAxisTitle": lit_bool(True),
                    "titleText": lit_str("Longitude (°E)"),
                    "titleColor": solid_color(TEXT_MUTED),
                    "labelColor": solid_color(TEXT_MUTED),
                    "fontSize": lit_num(8.5),
                    "start": lit_num(29.5),
                    "end": lit_num(32.7),
                    "gridlineShow": lit_bool(True),
                    "gridlineColor": solid_color(BORDER),
                    "gridlineStyle": lit_str("dotted"),
                }
            }],
            "valueAxis": [{
                "properties": {
                    "showAxisTitle": lit_bool(True),
                    "titleText": lit_str("Latitude (°N)"),
                    "titleColor": solid_color(TEXT_MUTED),
                    "labelColor": solid_color(TEXT_MUTED),
                    "fontSize": lit_num(8.5),
                    "start": lit_num(26.8),
                    "end": lit_num(31.8),
                    "gridlineShow": lit_bool(True),
                    "gridlineColor": solid_color(BORDER),
                    "gridlineStyle": lit_str("dotted"),
                }
            }],
            "plotArea": [{
                "properties": {
                    "color": solid_color(PLOT_BG),
                    "colorTransparency": lit_num(0),
                }
            }],
            "dataPoint": [
                {
                    "properties": {"fill": solid_color(color_hex)},
                    "selector": {
                        "data": [{
                            "scopeId": {
                                "Comparison": {
                                    "ComparisonKind": 0,
                                    "Left": col_field("Live Exceptions", "Exception Type"),
                                    "Right": {"Literal": {"Value": f"'{exc_val}'"}},
                                }
                            }
                        }]
                    },
                }
                for exc_val, color_hex in [
                    ("At Risk", ORANGE),
                    ("Stuck", YELLOW),
                    ("Silent", PURPLE),
                    ("Healthy", "#1E6F8C"),
                ]
            ],
            "markers": [{"properties": {"transparency": lit_num(15), "borderShow": lit_bool(False)}}],
            "bubbles": [{"properties": {"bubbleSize": lit_num(-5)}}],
        },
        vcos=vco_card_chrome(
            "Live Egypt Fleet Telemetry (GPS Ping Coordinates)",
            "Offline-safe scatter (ALX / DAM / PSD -> Cairo / Asyut) · bubble size = Delay Risk Score",
        ),
    )


def cf_otd_font_color(target_qref: str) -> dict[str, Any]:
    return {
        "properties": {
            "fontColor": {"solid": {"color": {"expr": meas_field("Key Metrics", "OTD Status Color")}}},
        },
        "selector": {
            "data": [{"dataViewWildcard": {"matchingOption": 1}}],
            "metadata": target_qref,
        },
    }


def cf_otd_icons(target_qref: str) -> dict[str, Any]:
    return {
        "properties": {
            "icon": {
                "kind": "Icon",
                "layout": lit_str("Before"),
                "verticalAlignment": lit_str("Middle"),
                "value": {
                    "expr": {
                        "Conditional": {
                            "Cases": [
                                {
                                    "Condition": {
                                        "Comparison": {
                                            "ComparisonKind": 2,
                                            "Left": meas_field("Key Metrics", "On-Time Delivery %"),
                                            "Right": {"Literal": {"Value": "0.95D"}},
                                        }
                                    },
                                    "Value": {"Literal": {"Value": "'CircleSymbolHigh'"}},
                                },
                                {
                                    "Condition": {
                                        "Comparison": {
                                            "ComparisonKind": 3,
                                            "Left": meas_field("Key Metrics", "On-Time Delivery %"),
                                            "Right": {"Literal": {"Value": "0.9D"}},
                                        }
                                    },
                                    "Value": {"Literal": {"Value": "'CircleSymbolLow'"}},
                                },
                                {
                                    "Condition": {
                                        "Comparison": {
                                            "ComparisonKind": 2,
                                            "Left": meas_field("Key Metrics", "On-Time Delivery %"),
                                            "Right": {"Literal": {"Value": "0.9D"}},
                                        }
                                    },
                                    "Value": {"Literal": {"Value": "'CircleSymbolMedium'"}},
                                },
                            ]
                        }
                    }
                },
            }
        },
        "selector": {
            "data": [{"dataViewWildcard": {"matchingOption": 1}}],
            "metadata": target_qref,
        },
    }


def cf_risk_icons(target_qref: str) -> dict[str, Any]:
    left_expr = agg_field("Live Exceptions", "Delay Risk Score", 1)
    return {
        "properties": {
            "icon": {
                "kind": "Icon",
                "layout": lit_str("Before"),
                "verticalAlignment": lit_str("Middle"),
                "value": {
                    "expr": {
                        "Conditional": {
                            "Cases": [
                                {
                                    "Condition": {
                                        "Comparison": {
                                            "ComparisonKind": 2,
                                            "Left": left_expr,
                                            "Right": {"Literal": {"Value": "40D"}},
                                        }
                                    },
                                    "Value": {"Literal": {"Value": "'CircleSymbolLow'"}},
                                },
                                {
                                    "Condition": {
                                        "Comparison": {
                                            "ComparisonKind": 3,
                                            "Left": left_expr,
                                            "Right": {"Literal": {"Value": "20D"}},
                                        }
                                    },
                                    "Value": {"Literal": {"Value": "'CircleSymbolHigh'"}},
                                },
                                {
                                    "Condition": {
                                        "Comparison": {
                                            "ComparisonKind": 2,
                                            "Left": left_expr,
                                            "Right": {"Literal": {"Value": "20D"}},
                                        }
                                    },
                                    "Value": {"Literal": {"Value": "'CircleSymbolMedium'"}},
                                },
                            ]
                        }
                    }
                },
            }
        },
        "selector": {
            "data": [{"dataViewWildcard": {"matchingOption": 1}}],
            "metadata": target_qref,
        },
    }


def cf_data_bar(target_qref: str, color_hex: str, min_val: float | None = None, max_val: float | None = None) -> dict[str, Any]:
    bars: dict[str, Any] = {
        "positiveColor": solid_color(color_hex),
        "negativeColor": solid_color(CRIMSON),
        "axisColor": solid_color(BORDER_SUBTLE),
        "reverseDirection": lit_bool(False),
        "hideText": lit_bool(False),
    }
    if min_val is not None and max_val is not None:
        bars["minValue"] = lit_num(min_val)
        bars["maxValue"] = lit_num(max_val)
    return {
        "properties": {"dataBars": bars},
        "selector": {"metadata": target_qref},
    }


def make_table(
    name: str, x: int, y: int, w: int, h: int, z: int,
    title: str, subtitle: str,
    projections: list[dict[str, Any]],
    sort_field: dict[str, Any] | None = None,
    sort_dir: str = "Descending",
    show_totals: bool = True,
    extra_values_cf: list[dict[str, Any]] | None = None,
    column_formatting: list[dict[str, Any]] | None = None,
    row_padding: int | None = None,
) -> dict[str, Any]:
    sort_def = None
    if sort_field:
        sort_def = {"sort": [{"field": sort_field, "direction": sort_dir}], "isDefaultSort": False}

    values_entries: list[dict[str, Any]] = [{
        "properties": {
            "fontFamily": lit_str("Segoe UI"),
            "fontSize": lit_num(8.5),
            "fontColorPrimary": solid_color(TEXT_BODY),
            "fontColorSecondary": solid_color(TEXT_BODY),
            "backColorPrimary": solid_color(SURFACE),
            "backColorSecondary": solid_color(SURFACE_ALT),
        }
    }]
    if extra_values_cf:
        values_entries.extend(extra_values_cf)

    objects: dict[str, Any] = {
        "columnHeaders": [{
            "properties": {
                "fontFamily": lit_str("Segoe UI Semibold"),
                "fontSize": lit_num(8.5),
                "fontColor": solid_color(CYAN),
                "backColor": solid_color(SURFACE_HEADER),
                "autoSizeColumnWidth": lit_bool(True),
                "columnAdjustment": lit_str("growToFit"),
            }
        }],
        "values": values_entries,
        "total": [{
            "properties": {
                "totals": lit_bool(show_totals),
                "fontFamily": lit_str("Segoe UI Bold"),
                "fontSize": lit_num(8.5),
                "fontColor": solid_color(TEXT_PRIMARY),
                "backColor": solid_color(SURFACE_TOTAL),
            }
        }],
        "grid": [{
            "properties": {
                "gridHorizontal": lit_bool(True),
                "gridHorizontalColor": solid_color(BORDER),
                "gridVertical": lit_bool(False),
                **({"rowPadding": lit_num(row_padding)} if row_padding is not None else {}),
            }
        }],
    }
    if column_formatting:
        objects["columnFormatting"] = column_formatting

    vcos = vco_card_chrome(title, subtitle, pad=8)
    vcos["stylePreset"] = [{"properties": {"name": lit_str("None")}}]

    return base_visual(
        name=name, x=x, y=y, w=w, h=h, z=z,
        visual_type="tableEx",
        query_state={"Values": {"projections": projections}},
        objects=objects,
        vcos=vcos,
        sort_def=sort_def,
    )


def make_page_json(page_id: str, display_name: str) -> dict[str, Any]:
    return {
        "$schema": PAGE_SCHEMA,
        "name": page_id,
        "displayName": display_name,
        "displayOption": "FitToPage",
        "height": 720,
        "width": 1280,
        "objects": {
            "background": [{
                "properties": {
                    "color": solid_color(OBSIDIAN),
                    "transparency": lit_num(0),
                }
            }],
            "outspace": [{
                "properties": {
                    "color": solid_color(WALLPAPER),
                    "transparency": lit_num(0),
                }
            }],
            "outspacePane": [{
                "properties": {
                    "backgroundColor": solid_color("#0B1324"),
                    "foregroundColor": solid_color(TEXT_PRIMARY),
                    "border": lit_bool(True),
                    "borderColor": solid_color(BORDER),
                    "checkboxAndApplyColor": solid_color(CYAN_ACCENT),
                    "inputBoxColor": solid_color(SURFACE),
                    "fontFamily": lit_str("Segoe UI"),
                    "titleSize": lit_num(11),
                    "headerSize": lit_num(10),
                    "searchTextSize": lit_num(9),
                    "width": lit_num(230),
                }
            }],
            "filterCard": [
                {
                    "properties": {
                        "backgroundColor": solid_color(SURFACE),
                        "foregroundColor": solid_color(TEXT_PRIMARY),
                        "inputBoxColor": solid_color(SURFACE_ALT),
                        "border": lit_bool(True),
                        "borderColor": solid_color(BORDER),
                        "textSize": lit_num(9),
                    },
                    "selector": {"id": "Available"},
                },
                {
                    "properties": {
                        "backgroundColor": solid_color("#16304F"),
                        "foregroundColor": solid_color(TEXT_PRIMARY),
                        "inputBoxColor": solid_color(SURFACE_ALT),
                        "border": lit_bool(True),
                        "borderColor": solid_color(CYAN),
                        "textSize": lit_num(9),
                    },
                    "selector": {"id": "Applied"},
                },
            ],
        },
    }


def make_custom_theme() -> dict[str, Any]:
    # Full dark-mode structural palette per re-theming-part-03.md
    return {
        "name": THEME_FILENAME,
        "dataColors": [
            SKY, CYAN, EMERALD, AMBER, CRIMSON, VIOLET, ORANGE, BLUE_MID,
            "#2DD4BF", "#A3E635", "#F472B6", TEXT_MUTED,
        ],
        "good": EMERALD,
        "neutral": AMBER,
        "bad": CRIMSON,
        "maximum": CYAN,
        "center": SKY,
        "minimum": "#1E3A5F",
        "null": TEXT_DIM,
        "foreground": TEXT_PRIMARY,
        "foregroundNeutralSecondary": TEXT_MUTED,
        "backgroundLight": BORDER,
        "foregroundNeutralTertiary": TEXT_DIM,
        "background": SURFACE,
        "backgroundNeutral": SURFACE_ALT,
        "tableAccent": CYAN_ACCENT,
        "textClasses": {
            "callout": {"fontSize": 22, "fontFace": "Segoe UI Bold", "color": TEXT_PRIMARY},
            "title": {"fontSize": 11, "fontFace": "Segoe UI Semibold", "color": TEXT_PRIMARY},
            "header": {"fontSize": 10, "fontFace": "Segoe UI Semibold", "color": CYAN},
            "label": {"fontSize": 9, "fontFace": "Segoe UI", "color": TEXT_BODY},
        },
        "visualStyles": {
            "tableEx": {
                "*": {
                    "columnHeaders": [{"autoSizeColumnWidth": True, "columnAdjustment": "growToFit"}],
                }
            },
        },
    }


def write_json(path: Path, obj: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def write_page(page_id: str, display_name: str, visuals: list[dict[str, Any]]) -> None:
    page_dir = PAGES_DIR / page_id
    vis_root = page_dir / "visuals"
    if vis_root.exists():
        shutil.rmtree(vis_root)
    write_json(page_dir / "page.json", make_page_json(page_id, display_name))
    for vis in visuals:
        write_json(vis_root / vis["name"] / "visual.json", vis)


def shared_header(prefix: str, active_page_id: str, page_subtitle: str) -> list[dict[str, Any]]:
    return [
        make_rect_shape(f"{prefix}hdr00000000001", 0, 0, 1280, 56, 100, HEADER_BG),
        make_rect_shape(f"{prefix}ln000000000001", 0, 56, 1280, 2, 150, CYAN_ACCENT),
        make_textbox(
            f"{prefix}ttl00000000002",
            x=18, y=5, w=606, h=46, z=200,
            lines=[
                ("LOGISTICS CONTROL TOWER", TEXT_PRIMARY, 14, True),
                (page_subtitle, "#67E8F9", 8.5, False),
            ],
        ),
        make_nav_button(f"{prefix}nv100000000003", 642, 8, 160, 300, "Executive Overview", PAGE_EXEC, active_page_id == PAGE_EXEC),
        make_nav_button(f"{prefix}nv200000000004", 810, 8, 160, 310, "Carrier Scorecards", PAGE_CARRIER, active_page_id == PAGE_CARRIER),
        make_nav_button(f"{prefix}nv300000000005", 978, 8, 160, 320, "Live SLA Monitor", PAGE_LIVE, active_page_id == PAGE_LIVE),
        make_reset_button(f"{prefix}rst00000000005", 1146, 8, 116, 330),
    ]


def build_page_executive() -> list[dict[str, Any]]:
    p = "p1"
    vis = shared_header(p, PAGE_EXEC, "DEPI Project 19  ·  Batch Analytics & Executive SLA Governance  ·  3,000 Shipments")
    vis += [
        make_textbox(
            f"{p}ctx00000000006", x=18, y=76, w=660, h=48, z=400,
            lines=[
                ("Executive Overview", TEXT_PRIMARY, 12, True),
                ("Monthly On-Time Delivery, port dwell & customs bottlenecks across Alexandria, Damietta & Port Said", TEXT_MUTED, 9, False),
            ],
        ),
        make_slicer(f"{p}sl100000000007", 718, 64, 174, 410, "Calendar", "Month Year", "Month"),
        make_slicer(f"{p}sl200000000008", 903, 64, 174, 420, "Carrier", "Carrier", "Carrier"),
        make_slicer(f"{p}sl300000000009", 1088, 64, 174, 430, "Port", "Port", "Origin Port"),
    ]
    # KPI row (y: 148..240, h=92, w=238, gap=13 -> right edge 1260)
    kpis: list[tuple[str, str, str, str, str | None, str]] = [
        ("Total Shipments", "TOTAL SHIPMENTS", SKY, TEXT_PRIMARY, "Delivered Active Context", CYAN),
        ("On-Time Delivery %", "ON-TIME DELIVERY %", EMERALD, EMERALD, "OTD Target Delta Label", EMERALD),
        ("Avg Port Dwell (hrs)", "AVG PORT DWELL", CYAN, TEXT_PRIMARY, None, TEXT_MUTED),
        ("Avg Customs Time (hrs)", "AVG CUSTOMS TIME", VIOLET, TEXT_PRIMARY, None, TEXT_MUTED),
        ("Avg Delay When Late (hrs)", "AVG DELAY (LATE)", CRIMSON, CRIMSON, "Late Count Context", ORANGE),
    ]
    for idx, (m_name, label, accent, val_hex, ref_m, ref_c) in enumerate(kpis):
        vis.extend(make_kpi_card(
            f"{p}kp{idx}000000000{idx}", 18 + idx * 251, 148, 238, 92, 500 + idx,
            m_name, label, accent, val_size=19, val_hex=val_hex,
            ref_measure=ref_m, ref_color=ref_c,
        ))
    vis += [
        make_combo_chart(
            f"{p}ch100000000020", 18, 250, 718, 222, 600,
            "Monthly Shipment Volume & On-Time Delivery %",
            "Columns = shipments (pickup month)  ·  Line = On-Time Delivery % (80–100% scale)",
            "Calendar", "Month Year",
            "Total Shipments", SKY,
            "On-Time Delivery %", EMERALD,
        ),
        make_bar_chart(
            f"{p}ch200000000021", 750, 250, 512, 222, 610,
            "Port Bottlenecks: Dwell vs. Customs (hrs)",
            "Average hours at port vs. customs clearance per Egyptian gateway",
            "Port", "Port",
            [("Avg Port Dwell (hrs)", CYAN, "Port Dwell (h)"), ("Avg Customs Time (hrs)", VIOLET, "Customs (h)")],
            sort_by_first_measure_desc=True,
            label_position="OutsideEnd",
            label_font_size=8,
            value_axis_end=36,
        ),
        make_bar_chart(
            f"{p}ch300000000022", 18, 482, 456, 224, 620,
            "Shipments by Lifecycle Stage",
            "Canonical progression: Picked Up → Delivered",
            "Shipments", "Status",
            [("Total Shipments", SKY, "Shipments")],
            sort_by_cat_asc=True,
            label_display_units=1,
            label_precision=0,
        ),
        make_table(
            f"{p}tb100000000023", 488, 482, 774, 224, 630,
            "Monthly SLA Performance Summary",
            "Aligned with dbt marts  ·  data bars = volume  ·  icons = SLA tier (≥95% / 90–95% / <90%)",
            [
                col_proj("Calendar", "Month Year", "Month"),
                meas_proj("Key Metrics", "Total Shipments", "Shipments"),
                meas_proj("Key Metrics", "Delivered Shipments", "Delivered"),
                meas_proj("Key Metrics", "On-Time Shipments", "On-Time"),
                meas_proj("Key Metrics", "Late Shipments", "Late"),
                meas_proj("Key Metrics", "On-Time Delivery %", "OTD %"),
                meas_proj("Key Metrics", "Avg Port Dwell (hrs)", "Dwell (h)"),
                meas_proj("Key Metrics", "Avg Customs Time (hrs)", "Customs (h)"),
                meas_proj("Key Metrics", "Avg Delay When Late (hrs)", "Delay (h)"),
            ],
            sort_field=col_field("Calendar", "Month Year"),
            sort_dir="Ascending",
            extra_values_cf=[
                cf_otd_font_color("Key Metrics.On-Time Delivery %"),
                cf_otd_icons("Key Metrics.On-Time Delivery %"),
            ],
            column_formatting=[
                cf_data_bar("Key Metrics.Total Shipments", BLUE),
            ],
        ),
    ]
    return vis


def build_page_carriers() -> list[dict[str, Any]]:
    p = "p2"
    vis = shared_header(p, PAGE_CARRIER, "Carrier Benchmarking  ·  FastLine (C1) vs. NileCargo (C2) vs. DeltaFreight (C3) vs. SlowWave (C4)")
    vis += [
        make_textbox(
            f"{p}ctx00000000006", x=18, y=76, w=660, h=48, z=400,
            lines=[
                ("Carrier Scorecards & Corridors", TEXT_PRIMARY, 12, True),
                ("Compare On-Time Delivery %, speed & lane transit duration over 4 months with 90% SLA target band", TEXT_MUTED, 9, False),
            ],
        ),
        make_slicer(f"{p}sl100000000007", 718, 64, 174, 410, "Calendar", "Month Year", "Month"),
        make_slicer(f"{p}sl200000000008", 903, 64, 174, 420, "Carrier", "Carrier", "Carrier"),
        make_slicer(f"{p}sl300000000009", 1088, 64, 174, 430, "Port", "Port", "Origin Port"),
    ]
    kpis: list[tuple[str, str, str, str, str | None, str]] = [
        ("Top Carrier OTD %", "BEST CARRIER OTD %", EMERALD, EMERALD, "Top Carrier Context", EMERALD),
        ("Lowest Carrier OTD %", "LOWEST CARRIER OTD %", CRIMSON, CRIMSON, "Lowest Carrier Context", CRIMSON),
        ("Carrier OTD Spread (pp)", "OTD GAP (BEST-WORST)", AMBER, AMBER, None, TEXT_MUTED),
        ("Avg Speed (km/h)", "FLEET AVG SPEED", CYAN, TEXT_PRIMARY, None, TEXT_MUTED),
        ("Avg Total Transit (hrs)", "FLEET AVG TRANSIT", SKY, TEXT_PRIMARY, None, TEXT_MUTED),
    ]
    for idx, (m_name, label, accent, val_hex, ref_m, ref_c) in enumerate(kpis):
        vis.extend(make_kpi_card(
            f"{p}kp{idx}000000000{idx}", 18 + idx * 251, 148, 238, 92, 500 + idx,
            m_name, label, accent, val_size=19, val_hex=val_hex,
            ref_measure=ref_m, ref_color=ref_c,
        ))
    # Field-driven dynamic color on Carrier OTD % benchmark bars
    otd_dynamic_bars = [{
        "properties": {
            "fill": {"solid": {"color": {"expr": meas_field("Key Metrics", "OTD Status Color")}}},
        },
        "selector": {"data": [{"roles": ["Category"]}]},
    }]
    # Amber -> Cyan gradient on Carrier Avg Speed bars
    speed_gradient_bars = [{
        "properties": {
            "fill": {
                "solid": {
                    "color": {
                        "expr": {
                            "FillRule": {
                                "Input": meas_field("Key Metrics", "Avg Speed (km/h)"),
                                "FillRule": {
                                    "linearGradient2": {
                                        "min": {"color": {"Literal": {"Value": f"'{AMBER}'"}}},
                                        "max": {"color": {"Literal": {"Value": f"'{CYAN}'"}}},
                                        "nullColoringStrategy": {"strategy": {"Literal": {"Value": "'asZero'"}}},
                                    }
                                },
                            }
                        }
                    }
                }
            }
        },
        "selector": {"data": [{"roles": ["Category"]}]},
    }]
    vis += [
        make_bar_chart(
            f"{p}ch100000000020", 18, 250, 512, 222, 600,
            "Carrier On-Time Delivery % Benchmark",
            "Color-coded: Emerald ≥95%  ·  Amber 90–95%  ·  Crimson <90%",
            "Carrier", "Carrier",
            [("On-Time Delivery %", SKY, "OTD %")],
            sort_by_first_measure_desc=True,
            data_point_override=otd_dynamic_bars,
        ),
        make_line_chart_sla(
            f"{p}ch200000000021", 544, 250, 718, 222, 610,
            "Monthly On-Time Delivery % Trend vs. 90% SLA Target",
            "Shaded red zone marks SLA breach below 90%  ·  y-axis scaled 78–100%",
            "Calendar", "Month Year",
            "Carrier", "Carrier",
            "On-Time Delivery %",
        ),
        make_bar_chart(
            f"{p}ch300000000022", 18, 482, 456, 224, 620,
            "Average Speed (km/h) by Carrier",
            "Gradient highlights FastLine vs. SlowWave pace (Spark eta_job)",
            "Carrier", "Carrier",
            [("Avg Speed (km/h)", CYAN, "Avg Speed (km/h)")],
            sort_by_first_measure_desc=True,
            data_point_override=speed_gradient_bars,
        ),
        make_table(
            f"{p}tb100000000023", 488, 482, 774, 224, 630,
            "Carrier × Lane Scorecard",
            "Sorted worst-first by OTD %  ·  icons = SLA tier  ·  bars = transit hours",
            [
                col_proj("Carrier", "Carrier"),
                col_proj("Lane", "Lane"),
                meas_proj("Key Metrics", "Total Shipments", "Shipments"),
                meas_proj("Key Metrics", "Delivered Shipments", "Delivered"),
                meas_proj("Key Metrics", "On-Time Delivery %", "OTD %"),
                meas_proj("Key Metrics", "Avg Port Dwell (hrs)", "Dwell (h)"),
                meas_proj("Key Metrics", "Avg Customs Time (hrs)", "Customs (h)"),
                meas_proj("Key Metrics", "Avg Total Transit (hrs)", "Transit (h)"),
            ],
            sort_field=meas_field("Key Metrics", "On-Time Delivery %"),
            sort_dir="Ascending",
            show_totals=False,
            extra_values_cf=[
                cf_otd_font_color("Key Metrics.On-Time Delivery %"),
                cf_otd_icons("Key Metrics.On-Time Delivery %"),
            ],
            column_formatting=[
                cf_data_bar("Key Metrics.Avg Total Transit (hrs)", CYAN_ACCENT),
            ],
        ),
    ]
    return vis


def build_page_live() -> list[dict[str, Any]]:
    p = "p3"
    vis = shared_header(p, PAGE_LIVE, "Real-Time Operations  ·  Mirrors sql/exception_report.sql  ·  Snapshot UTC 2026-12-07 02:45")
    vis += [
        make_textbox(
            f"{p}ctx00000000006", x=18, y=76, w=660, h=48, z=400,
            lines=[
                ("Live SLA Monitor & Exception Triage", TEXT_PRIMARY, 12, True),
                ("Active non-delivered shipments only  ·  At Risk (ETA > Promised)  ·  Stuck > 48h  ·  Silent GPS > 6h", TEXT_MUTED, 9, False),
            ],
        ),
        make_slicer(f"{p}sl100000000007", 718, 64, 174, 410, "Live Exceptions", "Exception Type", "Exception Type"),
        make_slicer(f"{p}sl200000000008", 903, 64, 174, 420, "Carrier", "Carrier", "Carrier"),
        make_slicer(f"{p}sl300000000009", 1088, 64, 174, 430, "Port", "Port", "Origin Port"),
    ]
    kpis: list[tuple[str, str, str, str, str | None, str]] = [
        ("Live Active Shipments", "ACTIVE SHIPMENTS", SKY, TEXT_PRIMARY, None, TEXT_MUTED),
        ("Total Exceptions", "TOTAL EXCEPTIONS", CRIMSON, CRIMSON, "Exception Rate Context", ORANGE),
        ("At Risk Shipments", "AT RISK (ETA>SLA)", ORANGE, ORANGE, None, TEXT_MUTED),
        ("Stuck > 48h Shipments", "STUCK > 48H", YELLOW, YELLOW, None, TEXT_MUTED),
        ("Silent GPS > 6h Shipments", "SILENT GPS > 6H", PURPLE, PURPLE, None, TEXT_MUTED),
    ]
    for idx, (m_name, label, accent, val_hex, ref_m, ref_c) in enumerate(kpis):
        vis.extend(make_kpi_card(
            f"{p}kp{idx}000000000{idx}", 18 + idx * 251, 148, 238, 92, 500 + idx,
            m_name, label, accent, val_size=20, val_hex=val_hex,
            ref_measure=ref_m, ref_color=ref_c,
        ))
    vis += [
        make_scatter_egypt_map(f"{p}ch100000000020", 18, 250, 626, 222, 600),
        make_bar_chart(
            f"{p}ch200000000021", 658, 250, 604, 222, 610,
            "Active SLA Exceptions by Carrier",
            None,
            "Carrier", "Carrier",
            [
                ("At Risk Shipments", ORANGE, "At Risk"),
                ("Stuck > 48h Shipments", YELLOW, "Stuck > 48h"),
                ("Silent GPS > 6h Shipments", PURPLE, "Silent > 6h"),
            ],
            sort_by_first_measure_desc=True,
            stacked=True,
            show_labels=False,
            show_totals=True,
            value_axis_end=4,
            value_axis_precision=0,
            preferred_category_width=20,
            inner_padding=12,
            card_pad=6,
        ),
        make_table(
            f"{p}tb100000000023", 18, 482, 1244, 224, 630,
            "Priority Active Exception Triage Queue",
            "Sorted by Delay Risk Score descending  ·  bars = 0–100 risk score  ·  icons = severity band",
            [
                col_proj("Live Exceptions", "Shipment ID"),
                col_proj("Carrier", "Carrier"),
                col_proj("Lane", "Lane"),
                col_proj("Live Exceptions", "Status"),
                col_proj("Live Exceptions", "Exception Type"),
                col_proj("Live Exceptions", "Delay Risk Score", "Risk Score"),
                col_proj("Live Exceptions", "Risk Band"),
                col_proj("Live Exceptions", "Hours in Status", "Hrs in Status"),
                col_proj("Live Exceptions", "Hours Since Ping", "Hrs No Ping"),
                col_proj("Live Exceptions", "ETA"),
                col_proj("Live Exceptions", "Promised Date"),
            ],
            sort_field=col_field("Live Exceptions", "Delay Risk Score"),
            sort_dir="Descending",
            show_totals=False,
            extra_values_cf=[
                cf_risk_icons("Live Exceptions.Delay Risk Score"),
            ],
            column_formatting=[
                cf_data_bar("Live Exceptions.Delay Risk Score", CRIMSON, min_val=0, max_val=100),
            ],
            row_padding=0,
        ),
    ]
    return vis


def main() -> None:
    # 1. Replace custom theme JSON (cache-busted GUID rotation)
    REG_RES_DIR.mkdir(parents=True, exist_ok=True)
    for old_theme in REG_RES_DIR.glob("LogisticsControlTowerTheme-*.json"):
        old_theme.unlink()
    write_json(REG_RES_DIR / THEME_FILENAME, make_custom_theme())

    # 2. Update report.json with theme registration
    report_path = DEF_DIR / "report.json"
    report = json.loads(report_path.read_text(encoding="utf-8"))
    report["$schema"] = REPORT_SCHEMA
    report["themeCollection"]["customTheme"] = {
        "name": THEME_FILENAME,
        "reportVersionAtImport": {"visual": "2.11.0", "report": "3.4.0", "page": "2.3.1"},
        "type": "RegisteredResources",
    }
    res_pkgs = [rp for rp in report.get("resourcePackages", []) if rp.get("name") != "RegisteredResources"]
    res_pkgs.append({
        "name": "RegisteredResources",
        "type": "RegisteredResources",
        "items": [{
            "name": THEME_FILENAME,
            "path": THEME_FILENAME,
            "type": "CustomTheme",
        }],
    })
    report["resourcePackages"] = res_pkgs
    # Strip Desktop-only properties rejected by PBIR 3.3.0 schema validation
    report.pop("linguisticSchemaSyncVersion", None)
    # Keep filter pane collapsed by default on open for maximum cockpit canvas width
    report.setdefault("objects", {})["outspacePane"] = [
        {"properties": {"expanded": lit_bool(False)}}
    ]
    write_json(report_path, report)

    # 3. Write pages.json
    write_json(PAGES_DIR / "pages.json", {
        "$schema": PAGES_SCHEMA,
        "pageOrder": [PAGE_EXEC, PAGE_CARRIER, PAGE_LIVE],
        "activePageName": PAGE_EXEC,
    })

    # 4. Write all 3 pages & visuals
    write_page(PAGE_EXEC, "Executive Overview", build_page_executive())
    write_page(PAGE_CARRIER, "Carrier Scorecards", build_page_carriers())
    write_page(PAGE_LIVE, "Live SLA Monitor", build_page_live())

    print("Generated Maritime Industrial Cockpit report & theme:", THEME_FILENAME)


if __name__ == "__main__":
    main()

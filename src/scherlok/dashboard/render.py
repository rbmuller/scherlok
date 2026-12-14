"""Render the dashboard view-model into a self-contained HTML string."""

from __future__ import annotations

import base64
from pathlib import Path

import jinja2

from scherlok.config import DEFAULT_THEME, VALID_THEMES
from scherlok.dashboard.assembler import _humanize_iso, assemble_view
from scherlok.store.sqlite import ProfileStore

MODULE_DIR = Path(__file__).parent
TEMPLATE_PATH = MODULE_DIR / "template.html"
STYLES_PATH = MODULE_DIR / "styles.css"

# Shipped inside the package, so an installed Scherlok embeds it too. The same
# file is website/assets/scherlok-icon.svg (README and docs).
LOGO_PATH = MODULE_DIR / "scherlok-icon.svg"
LOGO_MEDIA_TYPE = "image/svg+xml"


def render_dashboard(
    store: ProfileStore,
    days: int = 14,
    theme: str = DEFAULT_THEME,
    project_name: str = "scherlok",
    connection_string: str = "",
    dbt_context: dict | None = None,
    tables: list[str] | None = None,
) -> str:
    """Render the full dashboard HTML as a string.

    Args:
        store: ProfileStore to read from.
        days: Anomaly history window.
        theme: 'auto', 'dark', or 'light'.
        project_name: Display name for the project (header).
        connection_string: Connection URL (will be redacted before rendering).
        dbt_context: Optional dict with dbt project metadata. When None,
            the dbt context section is omitted.
        tables: Only show these tables (`scherlok connect --table`); None
            shows every table in the store.
    """
    if theme not in VALID_THEMES:
        raise ValueError(f"theme must be one of {sorted(VALID_THEMES)}, got {theme!r}")

    view = assemble_view(
        store,
        days=days,
        project_name=project_name,
        connection_string=connection_string,
        dbt_context=dbt_context,
        tables=tables,
    )

    css = STYLES_PATH.read_text(encoding="utf-8")
    logo_data_uri = _logo_data_uri()
    symptom_count = sum(len(i.symptoms) for i in view["incidents"])

    env = jinja2.Environment(
        loader=jinja2.FileSystemLoader(str(MODULE_DIR)),
        autoescape=jinja2.select_autoescape(["html"]),
        trim_blocks=True,
        lstrip_blocks=True,
    )
    env.filters["humanize_iso"] = _humanize_iso
    template = env.get_template("template.html")

    return template.render(
        **view,
        css=css,
        theme=theme,
        logo_data_uri=logo_data_uri,
        symptom_count=symptom_count,
    )


def _logo_data_uri() -> str:
    """Return a base64 data: URI for the embedded logo, or empty if missing."""
    if not LOGO_PATH.is_file():
        return ""
    payload = base64.b64encode(LOGO_PATH.read_bytes()).decode("ascii")
    return f"data:{LOGO_MEDIA_TYPE};base64,{payload}"

"""Resolve project root and src/ when notebooks run in Databricks workspace."""

from __future__ import annotations

import sys


def add_src_to_sys_path(dbutils) -> str:
    """
    Add the repo src/ folder to sys.path based on the running notebook location.

    Expected layout after project reorganization:
      <project_root>/notebooks/bronze|silver|gold/<notebook>
      <project_root>/src/<shared modules>
    """
    notebook_path = (
        "/Workspace"
        + dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
    )
    parts = [p for p in notebook_path.split("/") if p]

    if "notebooks" in parts:
        project_root = "/" + "/".join(parts[: parts.index("notebooks")])
    else:
        # Fallback for legacy flat bronze/silver/gold folders at repo root
        project_root = notebook_path.rsplit("/", 2)[0]

    src_path = f"{project_root}/src"
    if src_path not in sys.path:
        sys.path.insert(0, src_path)
    return src_path

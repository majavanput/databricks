"""Render the Jinja2 templates into Terraform files. Run this before terraform plan or apply."""

from pathlib import Path

from jinja2 import Environment, FileSystemLoader, StrictUndefined

HERE = Path(__file__).resolve().parent
NOTEBOOKS = HERE.parent / "notebooks"

env = Environment(
    loader=FileSystemLoader(HERE / "templates"),
    undefined=StrictUndefined,  # a typo in a template fails instead of rendering as empty text
    trim_blocks=True,
    keep_trailing_newline=True,
)

# Every .py file in notebooks/ becomes one databricks_notebook resource.
notebooks = sorted(path.stem for path in NOTEBOOKS.glob("*.py"))
if not notebooks:
    # Rendering an empty file would make Terraform delete every deployed notebook.
    raise SystemExit(f"No notebooks found in {NOTEBOOKS}")

output = HERE / "notebooks.generated.tf"
output.write_text(env.get_template("notebooks.tf.j2").render(notebooks=notebooks), encoding="utf-8")
print(f"Rendered {output.name}: {', '.join(notebooks)}")

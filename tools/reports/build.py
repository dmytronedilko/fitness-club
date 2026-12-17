#!/usr/bin/env python3
"""Build the lab report PDFs: reports/content/<course>/lab<N>.md -> one PDF per student.

    uv run --no-project --python 3.14 --with typst --with markdown-it-py --with pyyaml \
        python tools/reports/build.py [web-3]

Without an argument every report that has content is built. A content file starts with YAML
front matter holding `topic` (the lab topic from the course guide) and continues in Markdown.
Supported: headings, paragraphs, emphasis, code, lists, links, tables, images. A paragraph
`Таблиця: назва` right before a table is its caption; the alt text of an image is its caption.
Image paths are relative to the repository root (for example results/lab2/speedup.png).
`{{commit}}` is replaced with the current Git commit.
"""

import argparse
import datetime
import json
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import typst
import yaml
from markdown_it import MarkdownIt
from markdown_it.tree import SyntaxTreeNode

ROOT = Path(__file__).resolve().parents[2]
REPORTS = ROOT / "reports"
CONTENT_NAME = re.compile(r"lab([1-6])\.md")
TABLE_CAPTION = re.compile(r"^Таблиця:\s*(.+)$", re.DOTALL)


def string(text: str) -> str:
    """A Typst string literal; all text goes through it, so no Markdown text is parsed as Typst."""
    return '"' + text.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n") + '"'


class Converter:
    def __init__(self, assets: Path) -> None:
        self.assets = assets
        self.images = 0

    def inline(self, node: SyntaxTreeNode) -> str:
        out = []
        for child in node.children:
            match child.type:
                case "text":
                    if child.content:
                        out.append(f"#text({string(child.content)})")
                case "softbreak":
                    out.append(" ")
                case "hardbreak":
                    out.append("#linebreak()")
                case "code_inline":
                    out.append(f"#raw({string(child.content)})")
                case "strong":
                    out.append(f"#strong[{self.inline(child)}]")
                case "em":
                    out.append(f"#emph[{self.inline(child)}]")
                case "link":
                    href = str(child.attrs["href"])
                    body = self.inline(child)
                    out.append(f"#link({string(href)})[{body}]" if "://" in href else body)
                case "image":
                    out.append(self.image(child))
                case other:
                    raise ValueError(f"unsupported inline Markdown: {other}")
        return "".join(out)

    def image(self, node: SyntaxTreeNode) -> str:
        source = (ROOT / str(node.attrs["src"])).resolve()
        if not source.is_relative_to(ROOT) or not source.is_file():
            raise ValueError(f"image not found in the repository: {node.attrs['src']}")
        self.images += 1
        name = f"image{self.images}{source.suffix}"
        shutil.copy(source, self.assets / name)
        caption = node.content
        return f"#figure(image({string(name)}, width: 90%), caption: [#text({string(caption)})])"

    def table(self, node: SyntaxTreeNode, caption: str | None) -> str:
        rows = [row for section in node.children for row in section.children]
        columns = len(rows[0].children)
        cells = []
        for index, row in enumerate(rows):
            rendered = [f"[{self.inline(cell.children[0])}]" for cell in row.children]
            cells.append(f"table.header({', '.join(rendered)})," if index == 0 else ", ".join(rendered) + ",")
        table = f"table(columns: {columns}, {' '.join(cells)})"
        if caption is None:
            raise ValueError("a table needs a caption: put 'Таблиця: назва' in the paragraph before it")
        return f"#figure(kind: table, {table}, caption: [#text({string(caption)})])"

    def blocks(self, nodes: list[SyntaxTreeNode]) -> str:
        out = []
        caption: str | None = None
        for node in nodes:
            match node.type:
                case "heading":
                    out.append(f"#heading(level: {int(node.tag[1]) - 1 or 1})[{self.inline(node.children[0])}]")
                case "paragraph":
                    match_ = TABLE_CAPTION.match(node.children[0].content)
                    if match_:
                        caption = match_.group(1).strip()
                        continue
                    children = node.children[0].children
                    if len(children) == 1 and children[0].type == "image":
                        out.append(self.image(children[0]))  # a figure is a block, not part of a paragraph
                    else:
                        out.append(f"#par[{self.inline(node.children[0])}]")
                case "table":
                    out.append(self.table(node, caption))
                    caption = None
                case "fence" | "code_block":
                    lang = node.info.strip() if node.type == "fence" else ""
                    lang_arg = f", lang: {string(lang)}" if lang else ""
                    out.append(f"#raw(block: true{lang_arg}, {string(node.content.rstrip())})")
                case "bullet_list" | "ordered_list":
                    kind = "list" if node.type == "bullet_list" else "enum"
                    items = ", ".join(f"[{self.blocks(item.children)}]" for item in node.children)
                    out.append(f"#{kind}({items},)")
                case "blockquote":
                    out.append(f"#quote(block: true)[{self.blocks(node.children)}]")
                case "hr":
                    out.append("#line(length: 100%)")
                case other:
                    raise ValueError(f"unsupported Markdown block: {other}")
        return "\n\n".join(out)


def split_front_matter(text: str, path: Path) -> tuple[dict, str]:
    match_ = re.match(r"---\n(.*?)\n---\n(.*)", text, re.DOTALL)
    if not match_:
        sys.exit(f"{path}: expected YAML front matter with `topic`")
    front = yaml.safe_load(match_.group(1))
    if not front.get("topic"):
        sys.exit(f"{path}: front matter has no `topic`")
    return front, match_.group(2)


def commit() -> str:
    result = subprocess.run(["git", "rev-parse", "--short", "HEAD"], cwd=ROOT, capture_output=True, text=True)
    return result.stdout.strip() or "unknown"


def build(course: str, lab: int, path: Path, meta: dict) -> list[Path]:
    front, markdown = split_front_matter(path.read_text(encoding="utf-8"), path)
    markdown = markdown.replace("{{commit}}", commit())
    tree = SyntaxTreeNode(MarkdownIt("commonmark").enable("table").parse(markdown))

    built = []
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        body = Converter(work).blocks(tree.children)
        (work / "body.typ").write_text(body, encoding="utf-8")
        shutil.copy(REPORTS / "template.typ", work / "main.typ")
        for student in meta["students"]:
            surname = student.split()[0]
            values = {
                **{k: meta[k] for k in ("ministry", "university", "faculty", "department", "group", "city")},
                "teacher": meta["teacher"],
                "project": meta["project"],
                "course": meta["courses"][course],
                "topic": front["topic"],
                "lab": str(lab),
                "student": student,
                "year": str(datetime.date.today().year),
            }
            target = REPORTS / "out" / surname / course / f"ЛР{lab}_{surname}.pdf"
            target.parent.mkdir(parents=True, exist_ok=True)
            typst.compile(
                str(work / "main.typ"),
                output=str(target),
                font_paths=[str(REPORTS / "fonts")],
                sys_inputs={"meta": json.dumps(values, ensure_ascii=False)},
            )
            built.append(target)
    return built


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("lab", nargs="?", help="web-1 ... web-6 or dpc-1 ... dpc-6; all by default")
    args = parser.parse_args()
    if args.lab and not re.fullmatch(r"(web|dpc)-[1-6]", args.lab):
        parser.error("LAB must look like web-3 or dpc-6")

    meta = yaml.safe_load((REPORTS / "meta.yaml").read_text(encoding="utf-8"))
    jobs = []
    for course in ("web", "dpc"):
        for path in sorted((REPORTS / "content" / course).glob("lab*.md")):
            match_ = CONTENT_NAME.fullmatch(path.name)
            if match_ and args.lab in (None, f"{course}-{match_.group(1)}"):
                jobs.append((course, int(match_.group(1)), path))

    if args.lab and not jobs:
        course, lab = args.lab.split("-")
        sys.exit(f"no content yet: reports/content/{course}/lab{lab}.md")
    if not jobs:
        print("no report content yet (reports/content/<web|dpc>/lab<N>.md); nothing to build")
    for job in jobs:
        for target in build(*job, meta):
            print(target.relative_to(ROOT))


if __name__ == "__main__":
    main()

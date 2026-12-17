// Template of a lab report. Values come from `typst compile --input key=value` (tools/reports/build.py).
#let meta = json(bytes(sys.inputs.meta))

#set document(title: "Звіт з лабораторної роботи № " + meta.lab, author: meta.student)
#set page(
  paper: "a4",
  margin: (top: 20mm, right: 10mm, bottom: 20mm, left: 20mm),
  numbering: none,
)
#set text(font: "PT Serif", size: 14pt, lang: "uk")

// ---------------------------------------------------------------- title page
#align(center)[
  #upper(meta.ministry) \
  #upper(meta.university)
  #if meta.faculty != "" [ \ #meta.faculty ]
  #if meta.department != "" [ \ #meta.department ]
]
#v(1fr)
#align(center)[
  #text(size: 16pt, weight: "bold")[ЗВІТ] \
  з лабораторної роботи № #meta.lab \
  з дисципліни „#meta.course“
  #v(8mm)
  #text(weight: "bold")[#meta.topic]
  #v(8mm)
  Тема проєкту: #meta.project
]
#v(1fr)
#align(right, block(width: 75mm, align(left)[
  Виконав: \
  ст. гр. #meta.group \
  #meta.student
  #v(8mm)
  Перевірив: \
  #meta.teacher
]))
#v(1fr)
#align(center)[#meta.city #meta.year]
#pagebreak()

// ---------------------------------------------------------------- body
#set page(numbering: "1", number-align: top + right)
#set par(justify: true, leading: 0.95em, spacing: 0.95em, first-line-indent: (amount: 12.5mm, all: true))
#set heading(numbering: "1.1")
#show heading: set text(size: 14pt)
#show heading: set block(above: 1.6em, below: 1em)
#show raw: set text(font: "DejaVu Sans Mono", size: 10pt)
#show raw.where(block: true): set par(justify: false, leading: 0.55em, first-line-indent: 0pt)
#show raw.where(block: true): block.with(width: 100%, inset: 6pt, stroke: 0.5pt + luma(180))
#set table(stroke: 0.5pt, inset: 5pt)
#show table: set text(size: 12pt)
#show table: set par(justify: false, leading: 0.6em, first-line-indent: 0pt)
#set list(indent: 12.5mm)
#set enum(indent: 12.5mm)

// DSTU 3008:2015: "Рисунок 1 — Назва" below a figure, "Таблиця 1 — Назва" above a table.
#set figure.caption(separator: [ — ])
#show figure.where(kind: image): set figure(supplement: [Рисунок])
#show figure.where(kind: table): set figure(supplement: [Таблиця])
#show figure.where(kind: table): set figure.caption(position: top)
#show figure.where(kind: table): set block(breakable: true)

#include "body.typ"

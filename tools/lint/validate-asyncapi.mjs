// Validates an AsyncAPI 3.0 document with the official parser; exits with 1 on errors.
import { readFileSync } from "node:fs";
import parserPackage from "@asyncapi/parser";

const { Parser } = parserPackage;
const file = process.argv[2];
const { document, diagnostics } = await new Parser().parse(readFileSync(file, "utf8"));
const errors = diagnostics.filter((d) => d.severity === 0);
for (const d of errors) console.error(`${file}:${(d.range?.start.line ?? 0) + 1} ${d.message}`);
if (!document || errors.length > 0) process.exit(1);
console.log(`${file}: valid AsyncAPI ${document.version()}`);

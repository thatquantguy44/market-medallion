# What this proposes

A new offline Python command accepts exactly one local file path and counts lines containing something other than Unicode whitespace. It reads strict UTF-8 with universal newline handling and prints the count only after the complete read succeeds; argument, decoding, and file errors produce stderr diagnostics and exit 1 without a count. A standard-library subprocess test suite checks the observable behavior, input preservation, and relevant failure cases, with a conditional permission test.

# How the existing system works, per this document

The document does not describe an existing counting system or implementation. It describes the user's need for a repeatable, read-only local count and specifies a new `line_count.py` command to meet it. No existing state or migration is identified.

## Findings

None. The proposed workflow, failure boundary, definitions, and implementation steps are understandable from the document without project-specific prior knowledge.

Reviewer: egm-comprehension, completed. The reviewer confirmed reading the persona and the complete target, including both requested ranges. No additional context or standard was supplied.

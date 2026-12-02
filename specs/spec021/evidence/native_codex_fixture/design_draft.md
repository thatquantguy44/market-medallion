# Offline nonblank line count

* **Author:** test fixture
* **Status:** Draft
* **Date:** 2026-12-01

## Overview

A local command counts nonblank lines in one UTF-8 file and returns a count suitable for scripts. It runs offline using the Python standard library.

## The Problem

A user needs a repeatable count without altering the input or relying on a service. A late decoding or read failure must not be mistaken for a valid count.

## Goals

* Accept one local file path and print its nonblank line count as decimal digits followed by a newline, exiting 0.
* Treat whitespace-only lines as blank and an empty file as zero.
* Report invalid UTF-8, missing files, and permission errors clearly on stderr and exit 1.

## Non-Goals

Network access, recursive traversal, input writes, external dependencies, configuration, and additional features are excluded.

## Open Questions

None identified for this fixture.

## Critical User Journeys

### Count a file

* **Given:** A readable local UTF-8 file.
* **When:** The user runs `python3 line_count.py PATH`.
* **Then:** Standard output contains only the decimal count and a newline; the process exits 0 and leaves the input unchanged.

### Handle a failure

* **Given:** An inaccessible, missing, or invalid UTF-8 file.
* **When:** The user runs the command on that path.
* **Then:** It prints a clear diagnostic on stderr, no count on stdout, and exits 1.

## Technical Plan

The command parses exactly one path, opens it read-only as strict UTF-8 text, counts nonblank lines as it reads, and emits the result only after successful end of file. Python universal newline handling recognizes LF, CRLF, and CR. A line is blank if `str.strip()` returns an empty string, using Python's Unicode whitespace definition. An unterminated final line counts if nonblank. The CLI boundary maps decoding and file read errors to diagnostics and failure status.

```text
path argument -> read and decode -> count -> stdout after EOF
                         failure -> stderr and exit 1
```

## Alternatives Considered

* Whole-file loading reduces control flow but uses memory proportional to the whole file; line iteration retains at most a line.
* Chunk-level incremental decoding can bound line storage, but adds boundary state and complexity with no stated memory bound. Line iteration can consume memory proportional to the longest line.
* External tools and dependencies are excluded by the offline, standard-library-only requirement.

## Non-Functional Requirements

Read-only operation and no network access are required. Runtime grows with input size; memory can grow with the longest line. No persistent state or migration is introduced.

## Detailed Implementation Plan

1. Create `line_count.py` as the single command. Accept exactly one path argument; for missing or extra arguments write concise usage to stderr and exit 1. Open the path in text read mode with UTF-8, strict decoding, and universal newlines. Iterate lines, incrementing a count when stripping Unicode whitespace leaves content. Close the file and emit the decimal count plus newline only after reading succeeds. Catch decoding and operating-system open/read errors, identify the path and cause on stderr, exit 1, and emit no count. This file provides the required interface and behavior.
2. Create `test_line_count.py` using the standard library `unittest`, temporary files, and subprocess execution to verify the command's observable behavior. Cover empty input, mixed blank and nonblank lines including Unicode whitespace, LF/CRLF/CR and an unterminated last line, valid multibyte UTF-8, invalid UTF-8 after valid content, missing file, permission denied where the platform permits a reliable check, and missing/extra arguments. Assert stdout, stderr, and exit codes; verify input bytes remain unchanged. The permission case must skip with a stated reason if permissions cannot be enforced by the test environment.
3. Run `python3 -m unittest test_line_count` offline. No build or third-party tooling is required. Inspect the command for absence of network, recursion, and write operations.

*Drafted with EGM*

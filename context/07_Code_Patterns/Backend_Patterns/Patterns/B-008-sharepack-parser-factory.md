# B-008: Share Pack Parser Factory

**State**: stable
**Language**: Python 3.12+
**Layer**: Workflow / Parsing

## Intent
Detect Share Pack format (YAML or Excel) from the uploaded file, delegate to the right parser, and perform upload-time schema expansion for 2-tier Job source assets so validation and target-collision checks can run before the orchestrator does.

## When to use
- Every Share Pack upload (`POST /api/workflow/sharepack/upload_and_validate`).
- Tenant Pack upload (YAML only; reuses `yaml_parser.py` directly).

## When NOT to use
- Programmatic Share Pack construction in tests — instantiate the Pydantic model directly.

## Structure
```
workflow/parsers/
  ├── parser_factory.py
  │     ├── detect_format(file_bytes, filename) -> {"yaml" | "excel"}
  │     ├── parse(file_bytes, filename) -> ParsedSharePack
  │     └── expand_schema_jobs_at_upload(parsed, w_client | None)
  │           - 2-tier job source → discover member objects → emit 3-tier job specs
  │           - falls back to provisioning-time expansion if SDK/workspace unavailable
  ├── yaml_parser.py     # PyYAML → ParsedSharePack
  └── excel_parser.py    # openpyxl → ParsedSharePack
                           sheets: Metadata, Recipients, Shares, Pipelines, Jobs
```

## Key invariants
- [ ] Format detection by MIME / extension + magic-byte sniffing — never trust filename alone.
- [ ] Excel parser mirrors the YAML schema **exactly** — a sheet maps 1:1 to a top-level YAML key.
- [ ] Upload-time schema expansion is **best-effort**; if SDK is unavailable, provisioning-time expansion in `job_flow.py` takes over.
- [ ] Both parsers emit the **same** Pydantic model so downstream code never branches on format.

## Example (minimal)
```python
async def upload_and_validate(file: UploadFile, settings: Settings):
    content = await file.read()
    parsed = parse_factory.parse(content, file.filename)
    parse_factory.expand_schema_jobs_at_upload(parsed, w_client)   # mutates parsed
    return parsed
```

## Test strategy
- Round-trip both formats through `parse(...)` and assert equivalence on the resulting Pydantic models.
- Test `expand_schema_jobs_at_upload` with a mocked `w_client.tables.list()` returning 3 tables in the schema; assert 3 job specs emitted.
- Negative: malformed Excel (missing sheet) → `VALIDATION_FAILED` with a precise sheet/cell error.

## Related patterns
- B-004 Workflow Strategy Orchestrator (consumer).
- B-009 Async Queue Consumer (enqueues post-parse).

#!/usr/bin/env python3
"""
Generate ReDoc HTML from OpenAPI specification.

Creates HTML that displays APIs exactly like FastAPI's /redoc page.
Uses the same ReDoc CDN and structure as FastAPI. Requires serving via HTTP
(e.g. python -m http.server) since ReDoc loads the spec from a URL.

Usage:
    python scripts/generate_api_docs_html.py
    make generate-api-docs-html

Then serve and view:
    cd docs/html && python -m http.server 8080
    Open http://localhost:8080/api-docs.html
"""

import argparse
import shutil
import sys
from pathlib import Path


def generate_html(output_dir: Path) -> None:
    """Generate ReDoc HTML matching FastAPI's /redoc structure."""
    # Same structure as FastAPI get_redoc_html - uses redoc@2, Google Fonts
    html_content = """<!DOCTYPE html>
<html>
<head>
    <meta charset="utf-8"/>
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <link href="https://fonts.googleapis.com/css?family=Montserrat:300,400,700|Roboto:300,400,700" rel="stylesheet">
    <title>Delta Share API - ReDoc</title>
    <link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/redoc@2/bundles/redoc.standalone.css">
    <style>
        body { margin: 0; padding: 0; }
        .download-openapi-btn {
            position: fixed; top: 10px; right: 20px; z-index: 10000;
            background-color: #4990e2; color: white; padding: 10px 20px;
            border-radius: 4px; text-decoration: none; font-weight: 500;
            box-shadow: 0 2px 4px rgba(0,0,0,0.2);
        }
        .download-openapi-btn:hover { background-color: #357abd; color: white; }
    </style>
</head>
<body>
    <a href="openapi.json" download="openapi.json" class="download-openapi-btn">Download OpenAPI JSON</a>
    <redoc spec-url="openapi.json"></redoc>
    <script src="https://cdn.jsdelivr.net/npm/redoc@2/bundles/redoc.standalone.js"></script>
</body>
</html>
"""
    output_dir.mkdir(parents=True, exist_ok=True)
    (output_dir / "api-docs.html").write_text(html_content, encoding="utf-8")


def main() -> int:
    """Main entry point."""
    parser = argparse.ArgumentParser(description="Generate ReDoc HTML from OpenAPI spec")
    parser.add_argument(
        "--input",
        "-i",
        type=Path,
        default=Path(__file__).parent.parent / "apim_openapi" / "openapi.json",
        help="Input OpenAPI JSON file path",
    )
    parser.add_argument(
        "--output-dir",
        "-o",
        type=Path,
        default=Path(__file__).parent.parent.parent / "docs" / "html",
        help="Output directory for api-docs.html and openapi.json",
    )
    args = parser.parse_args()

    if not args.input.exists():
        print(f"Error: OpenAPI spec not found at {args.input}")
        print("Run 'make generate-openapi' first to generate the spec.")
        return 1

    args.output_dir.mkdir(parents=True, exist_ok=True)
    openapi_dest = args.output_dir / "openapi.json"
    shutil.copy2(args.input, openapi_dest)
    generate_html(args.output_dir)
    print(f"Generated: {args.output_dir / 'api-docs.html'}")
    print(f"Copied: {args.output_dir / 'openapi.json'}")
    print("")
    print("To view (must serve via HTTP):")
    print(f"  cd {args.output_dir} && python -m http.server 8080")
    print("  Open http://localhost:8080/api-docs.html")
    return 0


if __name__ == "__main__":
    sys.exit(main())

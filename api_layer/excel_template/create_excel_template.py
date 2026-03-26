#!/usr/bin/env python3
"""
SharePack Excel Template Generator (from CSVs).

Creates an Excel workbook from the CSV files in this directory (NEW strategy).
For all 3 strategies (NEW, UPDATE, DELETE), use: scripts/create_sample_excel.py

Usage:
    cd api_layer/excel_template && python create_excel_template.py
"""

from pathlib import Path

try:
    import pandas as pd
except ImportError:
    print("pandas not installed. Install with: pip install pandas openpyxl")
    exit(1)


def create_excel_template() -> bool:
    """Create Excel workbook from CSV files."""
    script_dir = Path(__file__).parent
    output_file = script_dir.parent / "sharepack_templates" / "sample_sharepack_new.xlsx"

    csv_files = {
        "metadata": "01_metadata.csv",
        "recipient": "02_recipient.csv",
        "share": "03_share.csv",
        "pipelines": "04_pipelines.csv",
    }

    print("Creating SharePack Excel Template (NEW strategy)...")
    print()

    dataframes = {}
    for sheet_name, csv_file in csv_files.items():
        csv_path = script_dir / csv_file
        if not csv_path.exists():
            print(f"File not found: {csv_file}")
            return False

        df = pd.read_csv(csv_path, sep=",")
        dataframes[sheet_name] = df
        print(f"  Loaded {csv_file}: {len(df)} rows, {len(df.columns)} columns")

    print()
    print(f"Writing to: {output_file}")

    with pd.ExcelWriter(output_file, engine="openpyxl") as writer:
        for sheet_name, df in dataframes.items():
            df.to_excel(writer, sheet_name=sheet_name, index=False)
            worksheet = writer.sheets[sheet_name]
            for idx, col in enumerate(df.columns):
                max_length = max(df[col].astype(str).map(len).max(), len(col)) + 2
                col_letter = chr(65 + idx) if idx < 26 else chr(64 + idx // 26) + chr(65 + idx % 26)
                worksheet.column_dimensions[col_letter].width = min(max_length, 55)

    print()
    print(f"Created {output_file.name}")
    print()
    print("Sheets:")
    for sheet_name, df in dataframes.items():
        print(f"  - {sheet_name}: {len(df)} rows")

    print()
    print("For all 3 strategies, run: python scripts/create_sample_excel.py")
    return True


if __name__ == "__main__":
    success = create_excel_template()
    exit(0 if success else 1)

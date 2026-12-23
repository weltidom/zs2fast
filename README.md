# zs2fast

A fast Python extension for converting Zwick ZS2 test machine files to Parquet format, written in Rust/PyO3.

## Features

- Fast gzip decompression and binary parsing of .zs2 files
- Extracts channel time-series data with automatic unit resolution
- Extracts evaluated parameters and test results with units
- Converts to Parquet format using Apache Arrow
- Built with PyO3 for seamless Python integration
- Supports Python 3.9–3.15 on Linux, macOS, and Windows

## Installation

### From PyPI

```bash
pip install zs2fast
```

### From Source

Requires Rust 1.88+ and Python 3.9+.

```bash
# Install maturin
pip install maturin

# Clone and build
git clone https://github.com/weltidom/zs2fast.git
cd zs2fast
maturin develop --release
```

## Usage

```python
import zs2fast
import polars as pl

# Convert a .zs2 file to raw long-format Parquet
# Useful for exploring binary structure and raw values
zs2fast.zs2_to_parquet("input.zs2", "output.parquet", include_u32=False)
# columns: series, subtype, index, value

# Export channel time-series with semantic names and units
zs2fast.zs2_channels_to_parquet("input.zs2", "channels.parquet")
# columns: sample_idx, channel_idx, channel_name, unit, timepoint, value, data_type
channels = pl.read_parquet("channels.parquet")
print(channels.filter(pl.col('unit').is_not_null()).head())

# Export the parameters stored on each sample (Bruchbild, dimensions, settings, etc.)
# Calculated results such as max force are not included, see sample results below
zs2fast.zs2_export_enriched_params_to_parquet("input.zs2", "params.parquet")
# columns: sample_idx, param_id, short_name, param_name, unit, value, value_text
params = pl.read_parquet("params.parquet")
print(params.filter(pl.col('value').is_not_null()).head())

# Export all per-sample results, including calculated ones (max force, elongation, etc.)
zs2fast.zs2_export_sample_results_to_parquet("input.zs2", "sample_results.parquet")
# columns: sample_id, result_id, result_name, unit, value_text, value
sample_results = pl.read_parquet("sample_results.parquet")
print(sample_results.head())
```

## Which Parameter Export Should I Use?

Both APIs read the per-sample `ParameterListe`, but they optimize for different goals.

| Function | Primary goal | Output columns | Notes |
|---|---|---|---|
| `zs2_export_enriched_params_to_parquet` | Build a normalized parameter table with strong metadata enrichment | `sample_idx, param_id, short_name, param_name, unit, value, value_text` | Best for analysis tables where stable names/units matter most. Does not include calculated results |
| `zs2_export_sample_results_to_parquet` | Preserve per-sample result rows as stored/evaluated in `ParameterListe` | `sample_id, result_id, result_name, unit, value_text, value` | Includes calculated results (max force, elongation, etc.). Branch-aware parsing avoids nested/outer path collisions |

### Practical Rule

- Use `zs2_export_enriched_params_to_parquet` when you want a canonical analysis-ready table of the sample's parameters.
- Use `zs2_export_sample_results_to_parquet` when you want calculated results, or the closest representation of per-sample evaluated result entries.

## Naming and Deprecation

Preferred names:

- `zs2_export_enriched_params_to_parquet`
- `zs2_export_sample_results_to_parquet`

Legacy names remain supported but now emit runtime `DeprecationWarning`:

- `zs2_evaluated_params_to_parquet`
- `zs2_parameterliste_results_to_parquet`

Use the new names in notebooks and scripts going forward.

## Unit Resolution

The parser automatically resolves measurement units using a 3-tier strategy:

1. **Direct unit name** (`EinheitName` field) — Direct unit symbol (mm, N, MPa, etc.)
2. **Unit table** (key from `UnitTableName` for channels, `QS_ValSetting` for parameters) — Uses the base unit the file declares in its `/UnitTables` section (UT_Length → mm, UT_Force → N, etc.)
3. **Fallback inference** — Only if the file has no matching unit table: infers units from the table key name

Channels typically use tier 1–2, while evaluated parameters primarily use tiers 2–3. This ensures maximum unit coverage across different .zs2 file structures.

In every export, `unit` is the unit the value is stored in, which can differ from the unit
testXpert displays. For example, testXpert may show a maximum force as stress in MPa, while
the file stores the force in N. In that case the export says `N`; divide by the cross-section to
get MPa.

## Development

### Build

```bash
maturin build --release
```

Note: for this PyO3 extension module on macOS, prefer `maturin build`/`maturin develop`.
Running plain `cargo build --release` can fail during linking, either with unresolved
Python symbols (`_Py*`, `__Py_*`) or with `library 'python3.x' not found`.

### Lint

```bash
cargo fmt
cargo clippy
```

### Test

```bash
cargo test
```

If linking fails with `library 'python3.x' not found` (this happens with the Python
bundled with macOS), skip linking against Python:

```bash
PYO3_BUILD_EXTENSION_MODULE=1 cargo test
```

## License

See LICENSE file for details.

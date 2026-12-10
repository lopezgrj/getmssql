# getmssql Specification

## 1. Purpose

`getmssql` is a command-line utility for inspecting and exporting data from a Microsoft SQL Server database.

The application shall:

- List the base tables available in the configured database.
- List the columns of a named table or view.
- Download rows from a table or view to a file or embedded database.
- Support JSON, TSV, CSV, SQLite3, and DuckDB output.
- Support exporting a selected subset of fields.
- Report progress and elapsed time for exports.
- Allow existing SQLite3 and DuckDB tables to be replaced only after explicit confirmation.

## 2. Scope

This specification defines the command-line interface and export behavior implemented by the `getmssql` executable. It covers SQL Server connection configuration, command syntax, output formats, overwrite behavior, progress reporting, and error handling.

## 3. Runtime and Dependencies

- The application shall run on Go 1.27.5 or newer.
- It shall connect to Microsoft SQL Server through the `sqlserver` Go SQL driver.
- SQLite3 and DuckDB drivers shall be available to the executable.
- Environment configuration shall be supported through a `.env` file in the current working directory or through process environment variables.
- Internet access is not required after dependencies are installed.

## 4. Configuration

### 4.1 Required connection parameters

The following values are required:

| Parameter | Environment variable | Persistent CLI flag |
|---|---|---|
| SQL Server host or IP | `MSSQL_SERVER` | `--server` |
| SQL Server port | `MSSQL_PORT` | `--port` |
| SQL Server username | `MSSQL_USER` | `--user` |
| SQL Server password | `MSSQL_PASSWORD` | `--password` |
| Database name | `MSSQL_DATABASE` | `--database` |

The `download` command also accepts `--database`.

### 4.2 Precedence

For connection parameters, command-line flags shall take precedence over environment variables. The precedence shall be:

1. `--database` for `download`, when supplied.
2. The applicable persistent `--server`, `--port`, `--user`, `--password`, or `--database` flag.
3. The corresponding `MSSQL_*` environment variable.

A missing required parameter shall produce an error naming the missing parameter or parameters.

### 4.3 Connection behavior

- The application shall load `.env` configuration automatically when the command runs.
- The SQL Server connection shall have encryption disabled by default.
- The application shall open a database connection pool and verify it with `Ping` before executing a command.
- A successful ping shall print `Connected to MSSQL successfully!`.
- The database connection shall be closed after the command completes.
- Interrupt and termination signals shall cancel operation context where supported.

## 5. Command-Line Interface

The executable name is `getmssql`. Commands shall use Cobra command behavior, including argument validation and command help.

### 5.1 Root command

```text
getmssql [flags]
```

The root command exposes persistent connection flags and the following subcommands:

- `tables`
- `fields`
- `download`
- `version`

**Acceptance criteria**

- Running `getmssql --help` shall exit successfully and display the available commands and persistent connection flags.
- Running `getmssql` without a subcommand shall display help or usage information and shall not connect to SQL Server.
- Running an unknown subcommand shall return a Cobra usage error and exit with status `1`.
- Supplying any persistent connection flag shall affect the corresponding command's connection configuration.

### 5.2 `tables`

```text
getmssql tables
```

The command shall query SQL Server for base tables and print the table names in ascending name order.

Expected output structure:

```text
Tables in the database:
<table_name>
<table_name>
```

Views shall not be included in this listing.

**Acceptance criteria**

- Given valid connection settings, `getmssql tables` shall connect successfully and print `Tables in the database:` followed by each base-table name.
- Table names shall appear in ascending database-returned order.
- With missing connection parameters or a failed connection, the command shall return a contextual error and exit with status `1`.
- If the metadata query fails, no table list shall be claimed as successful and the command shall return a contextual error.

### 5.3 `fields`

```text
getmssql fields <table_name>
```

The command shall return an error when `table_name` is omitted. It shall query column metadata for the named table or view and print:

- Column name
- SQL data type
- Whether the column is nullable

Expected output structure:

```text
Fields in table '<table_name>':
Column Name    Type    Nullable
<name>         <type>  <YES|NO>
```

Columns shall be ordered by their ordinal position.

**Acceptance criteria**

- Running `getmssql fields` without `<table_name>` shall return a command-argument error and exit with status `1`.
- Given a valid table or view name, the command shall print `Fields in table '<table_name>':`, the header, and one row per column.
- Column rows shall appear in ordinal position and include name, SQL type, and nullable value.
- If the table or view cannot be found or is invalid, the command shall add the schema-qualified-name guidance in section 10.

### 5.4 `download`

```text
getmssql download [--fields=<file>] [--format=<format>] [--database=<database>] <table_name>
```

The command shall accept one or more positional arguments because it uses `cobra.MinimumNArgs(1)`. The first positional argument is the table or view name and is the export target. Additional positional arguments are accepted by the command's argument validator but are not used by the initial implementation.

Supported flags:

| Flag | Default | Description |
|---|---|---|
| `--fields` | empty | Text file containing column names, one column per line |
| `--format` | `json` | `json`, `tsv`, `csv`, `sqlite3`, or `duckdb` |
| `--database` | empty | SQL Server database name for this command |

Persistent connection flags shall also be accepted.

The format names shall be matched exactly as defined. An unsupported format shall not silently export JSON.

**Acceptance criteria**

- Running `getmssql download` without `<table_name>` shall return a command-argument error and exit with status `1`.
- Running `getmssql download --format=<unsupported> <table_name>` shall return an unsupported-format error before opening a SQL Server connection.
- With no `--format`, the command shall use JSON output.
- With `--fields=<file>`, the command shall select only nonblank, trimmed field names from the file and shall return an error for a missing, unreadable, or empty file.
- With `--format=json|tsv|csv|sqlite3|duckdb`, the command shall produce the output described in section 8 and print progress plus final completion information.
- The `--database` flag shall override the persistent flag and environment database in that order as described in section 4.
- A nonexistent or invalid table/view shall produce the invalid-table guidance in section 10.

### 5.5 `version`

```text
getmssql version
```

The command shall print:

```text
getmssql version 1.0.0
```

**Acceptance criteria**

- Running `getmssql version` shall print exactly `getmssql version 1.0.0` and exit with status `0`.
- The command shall not establish a SQL Server connection or require connection environment variables.

## 6. Field Selection

When `--fields` is supplied, the application shall read the named text file.

- Blank lines shall be ignored.
- Leading and trailing whitespace shall be trimmed from field names.
- Duplicate or invalid field names are handled by SQL Server and shall produce an export error.
- A file containing no field names shall produce `no fields found in file: <path>`.
- An unreadable or nonexistent file shall produce a descriptive file-reading error.

The export shall select only the fields listed in the file.

## 7. Query and Export Behavior

### 7.1 Row count

Before querying the export rows, the application shall count the source rows. The count shall be used to show the total at the start of the export.

Expected start message:

```text
Starting download of table '<table>'... (total rows: <count>)
```

When a fields file is used:

```text
Starting download of table '<table>' with fields from '<file>'... (total rows: <count>)
```

### 7.2 Row streaming

- Source rows shall be queried and streamed rather than loaded into memory as a whole.
- Columns shall be obtained from the SQL result set.
- File, SQLite3, and DuckDB writers shall receive the same streamed row interface.
- A source row iteration error shall abort the export and return a descriptive error.

### 7.3 Progress

- Progress shall be emitted for every 1,000 downloaded rows.
- Database exports shall additionally use a 10,000-row transaction batch.
- The application shall print the final downloaded row count.
- The application shall print elapsed export time.

For file exports, a progress line shall use row-count updates and then print:

```text
Total rows downloaded: <count>
Table '<table>' data written to <filename> in <elapsed>
```

For SQLite3 and DuckDB exports:

```text
Table '<table>' data written to <database_file> (table: <table>) in <elapsed>
```

## 8. Output Formats

### 8.1 JSON

- Default format: `json`
- Output filename: `<table>.json`
- `<table>` shall be lowercased for the filename.
- The file shall contain a JSON array.
- An array element shall be an object keyed by the source column names.
- `time.Time` values shall be serialized as `YYYY-MM-DD`.
- Byte arrays and SQL text values shall be converted to strings.
- Numeric byte-array strings shall be parsed as integers or floating-point values when possible.
- JSON output shall be readable and valid, including for an empty result set.

### 8.2 TSV

- Output filename: `<table>.tsv`
- The first line shall contain column names separated by tab characters.
- Subsequent lines shall contain one row per line with tab-separated values.
- `NULL` shall be represented as an empty field.
- The output shall contain no extra quoting or escaping that changes the value format.

### 8.3 CSV

- Output filename: `<table>.csv`
- The first line shall contain column names.
- Subsequent lines shall contain one exported row per line.
- Standard comma-separated CSV syntax shall be used.
- `NULL` shall be represented as an empty field.
- Fields containing commas, line breaks, or quotes shall be quoted and escaped according to CSV conventions.

### 8.4 SQLite3

- Output file: `<table>.sqlite3`
- Destination table name shall be the source table name lowercased.
- Destination columns shall be created as text columns.
- Source column names shall be preserved.
- Rows shall be inserted in batches of 10,000 through transactions.
- Existing destination tables shall trigger a confirmation prompt.

Prompt format:

```text
Table '<table>' already exists in <table>.sqlite3. Delete and recreate? (y/N):
```

Behavior:

- `y` shall drop and recreate the table.
- An empty response or any response other than `y` shall abort without exporting rows.
- Confirmation shall be case-insensitive with surrounding whitespace ignored.

### 8.5 DuckDB

- Output file: `<table>.duckdb`
- Destination table name shall be the source table name lowercased.
- Destination columns shall be created as text columns.
- Source column names shall be preserved.
- Rows shall be inserted in batches of 10,000 through transactions.
- Existing destination tables shall trigger the same overwrite confirmation behavior as SQLite3.

Prompt format:

```text
Table '<table>' already exists in <table>.duckdb. Delete and recreate? (y/N):
```

## 9. Identifier and SQL Safety

- SQL Server table and column identifiers shall be quoted or otherwise parameterized as appropriate.
- The application shall validate or preserve table and column names supplied by users and field files so the export does not accidentally target another object.
- A schema-qualified table name shall be supported when the SQL Server context accepts it.
- A SQL error caused by a nonexistent or invalid table shall advise the user to verify the name and, if applicable, use a fully qualified `schema.table` name.

## 10. Error Handling

The application shall surface errors in two ways:

1. Cobra shall return command errors for invalid usage or execution failures.
2. Database/export modules shall wrap operational errors with contextual messages.

Unless otherwise stated, operational errors shall be written to stderr by the executable and shall exit with status `1`. The process shall not print a success completion line after an error.

| Condition | Detection | Required response | Output status |
|---|---|---|---|
| Unknown command or missing required argument | Cobra argument validation | Print Cobra usage/error text | Nonzero; status `1` |
| Unsupported export format | `download` format validation | `unsupported format "<value>": must be one of json, tsv, csv, sqlite3, duckdb` | Nonzero; status `1` |
| Missing connection parameter | `withDB` validation | `missing required connection parameters: <comma-separated names>` | Nonzero; status `1` |
| `.env` cannot load | `godotenv.Load` | Continue with process environment if load fails; no standalone error is required | Continue |
| SQL pool cannot be created | `sqlOpen` failure | `error creating connection pool: <cause>` | Nonzero; status `1` |
| SQL Server ping fails | `dbPing` failure | `cannot connect to database: <cause>` | Nonzero; status `1` |
| Tables query fails | SQL Server metadata query | `error querying tables: <cause>` | Nonzero; status `1` |
| Table-name scan fails | Row scan | `error scanning table name: <cause>` | Nonzero; status `1` |
| Table metadata query fails | SQL Server metadata query | `error querying fields: <cause>` | Nonzero; status `1` |
| Field metadata scan fails | Row scan | `error scanning field: <cause>` | Nonzero; status `1` |
| Fields file cannot be read | `os.ReadFile` failure | `error reading fields file: <cause>` | Nonzero; status `1` |
| Fields file has no names | Empty or whitespace-only file | `no fields found in file: <path>` | Nonzero; status `1` |
| Source row count fails | `QueryRow(...).Scan` failure | `could not get total row count: <cause>` | Nonzero; status `1` |
| Source query fails | SQL Server row query | `error querying table rows: <cause>` | Nonzero; status `1` |
| Source column metadata fails | `Rows.Columns` failure | `error getting columns: <cause>` | Nonzero; status `1` |
| Source row iteration fails | `Rows.Err` or row scan failure | Contextual `row error: <cause>` or scan error | Nonzero; status `1` |
| Text output cannot be created | `os.Create` failure | `error creating output file: <cause>` | Nonzero; status `1` |
| JSON/CSV/TSV write fails | Encoding or file write failure | Contextual output-writing error | Nonzero; status `1` |
| SQLite3 or DuckDB cannot open | Destination `sql.Open` failure | `error opening SQLite3 database: <cause>` or `error opening DuckDB database: <cause>` | Nonzero; status `1` |
| Existing-table check fails | Destination metadata query | Contextual existence-check error | Nonzero; status `1` |
| Existing table is not replaced | User enters no or an empty response | Print `Aborted by user.` and return without writing | Status `0` |
| Existing table drop fails | Destination `DROP TABLE` failure | `error dropping table in SQLite3/DuckDB: <cause>` | Nonzero; status `1` |
| Destination table create fails | Destination `CREATE TABLE` failure | `error creating table in SQLite3: <cause>` or contextual DuckDB create error | Nonzero; status `1` |
| Transaction begin fails | Destination `Begin` failure | `error starting SQLite3/DuckDB transaction: <cause>` | Nonzero; status `1` |
| Batch prepare fails | Destination `Prepare` failure | `error preparing SQLite3/DuckDB statement: <cause>` | Nonzero; status `1` |
| Batch insert fails | Destination `Exec` failure | `error inserting row into SQLite3/DuckDB: <cause>` | Nonzero; status `1` |
| Batch commit fails | Destination `Commit` failure | `error committing SQLite3/DuckDB transaction: <cause>` | Nonzero; status `1` |
| Interrupted by SIGINT/SIGTERM | Signal context cancellation | Print cancellation message where supported and return a nonzero cancellation error | Nonzero; status `1` |
| Table or view is invalid/missing | Recognized SQL/table error | Append the schema-qualified-name guidance below | Nonzero; status `1` |

Invalid-table diagnostics shall include, where recognized, this guidance:

```text
verifica que el nombre de la tabla o vista exista en la base de datos y esté correctamente escrito.
si pertenece a otro esquema, usa el nombre completo (por ejemplo: esquema.tabla)
```

## 11. Cancellation

- SIGINT and SIGTERM shall cause database and database-export operations to cancel where supported.
- SQLite3 and DuckDB row writers shall stop and report:

```text
Aborted by user (Ctrl-C)
```

- A cancellation shall return an error and shall not report the export as successfully completed.

## 12. Testing Requirements

The repository shall maintain automated tests for:

- Required environment and flag behavior.
- Successful and failing SQL Server connections.
- Command help and argument validation.
- Listing tables and fields.
- Counting rows and building source queries.
- Field-file parsing and empty or missing field files.
- JSON, TSV, and CSV file output.
- Empty result sets.
- Progress and batch behavior.
- SQLite3 table detection, overwrite confirmation, insertion, and failure paths.
- DuckDB table detection, overwrite confirmation, insertion, and failure paths.
- Invalid table diagnostics.
- Dependency injection for database, file, SQLite3, and DuckDB operations.

## 13. Non-Goals

The initial specification does not define:

- Remote or interactive authentication.
- Password encryption or credential storage.
- Automatic file rotation.
- Arbitrary output directory selection.
- A graphical interface.
- Schema migrations or destination database configuration.
- Automatic format detection from file extensions.

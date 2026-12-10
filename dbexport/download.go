package dbexport

import (
	"database/sql"
	"fmt"
	"os"
	"strings"
	"time"
)

type DuckDBWriter func(rows Rows, cols []string, table string, start time.Time) error
type SQLiteWriter func(rows Rows, cols []string, table string, start time.Time) error
type FileWriter func(rows Rows, cols []string, table string, asTSV, asCSV bool, start time.Time) error

// DownloadTableWithWriters allows dependency injection for writer functions (for testing).
func DownloadTableWithWriters(
	db *sql.DB,
	table string,
	fieldsFile string,
	asTSV, asCSV, asSQLite, asDuckDB bool,
	duckDBWriter DuckDBWriter,
	sqliteWriter SQLiteWriter,
	fileWriter FileWriter,
) error {
	start := time.Now()
	query, err := BuildSelectQuery(table, fieldsFile)
	if err != nil {
		return err
	}

	// Get total row count
	var totalRows int
	countQuery := fmt.Sprintf("SELECT COUNT(*) FROM %s", quoteTableIdentifier(table))
	err = db.QueryRow(countQuery).Scan(&totalRows)
	if err != nil {
		return fmt.Errorf("could not get total row count: %w", err)
	}

	fmt.Printf("Starting download of table '%s'%s... ", table, func() string {
		if fieldsFile != "" {
			return fmt.Sprintf(" with fields from '%s'", fieldsFile)
		} else {
			return ""
		}
	}())
	fmt.Printf("(total rows: %d)\n", totalRows)

	rows, err := db.Query(query)
	if err != nil {
		return fmt.Errorf("error querying table rows: %w", err)
	}
	defer rows.Close()

	cols, err := rows.Columns()
	if err != nil {
		return fmt.Errorf("error getting columns: %w", err)
	}

	var writeErr error
	switch {
	case asDuckDB:
		writeErr = duckDBWriter(rows, cols, table, start)
	case asSQLite:
		writeErr = sqliteWriter(rows, cols, table, start)
	default:
		writeErr = fileWriter(rows, cols, table, asTSV, asCSV, start)
	}
	if writeErr != nil {
		return writeErr
	}
	return nil
}

// DownloadTable exports a table to the selected format using the default writers.
func DownloadTable(db *sql.DB, table string, fieldsFile string, asTSV, asCSV, asSQLite, asDuckDB bool) error {
	return DownloadTableWithWriters(db, table, fieldsFile, asTSV, asCSV, asSQLite, asDuckDB, WriteDuckDBRows, WriteSQLite, WriteFileOutputRows)
}

// BuildSelectQuery builds a SELECT query for the given table and optional fields file.
func BuildSelectQuery(table, fieldsFile string) (string, error) {
	quotedTable := quoteTableIdentifier(table)
	if fieldsFile != "" {
		data, err := os.ReadFile(fieldsFile)
		if err != nil {
			return "", fmt.Errorf("error reading fields file: %w", err)
		}
		var fields []string
		lines := strings.Split(string(data), "\n")
		for _, line := range lines {
			trimmed := strings.TrimSpace(line)
			if trimmed != "" {
				fields = append(fields, trimmed)
			}
		}
		if len(fields) == 0 {
			return "", fmt.Errorf("no fields found in file: %s", fieldsFile)
		}
		quotedFields := make([]string, len(fields))
		for i, field := range fields {
			quotedFields[i] = quoteColumnIdentifier(field)
		}
		return fmt.Sprintf("SELECT %s FROM %s", strings.Join(quotedFields, ", "), quotedTable), nil
	}
	return fmt.Sprintf("SELECT * FROM %s", quotedTable), nil
}

func quoteTableIdentifier(table string) string {
	parts := strings.Split(table, ".")
	for i, part := range parts {
		part = strings.Trim(part, "[]")
		parts[i] = "[" + strings.ReplaceAll(part, "]", "]]") + "]"
	}
	return strings.Join(parts, ".")
}

func quoteColumnIdentifier(column string) string {
	column = strings.Trim(column, "[]")
	return "[" + strings.ReplaceAll(column, "]", "]]") + "]"
}

package dbexport

import (
	"database/sql"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"
)

// WriteFileOutput writes table data to a file in CSV, TSV, or JSON format.
func WriteFileOutput(rows *sql.Rows, cols []string, table string, asTSV, asCSV bool, start time.Time) error {
	var filename string
	if asCSV {
		filename = fmt.Sprintf("%s.csv", strings.ToLower(table))
	} else if asTSV {
		filename = fmt.Sprintf("%s.tsv", strings.ToLower(table))
	} else {
		filename = fmt.Sprintf("%s.json", strings.ToLower(table))
	}
	file, err := os.Create(filename)
	if err != nil {
		return fmt.Errorf("error creating output file: %w", err)
	}
	defer file.Close()

	rowCount := 0
	csvWriter := csv.NewWriter(file)
	if asTSV {
		csvWriter.Comma = '\t'
	}
	if asCSV || asTSV {
		if err := csvWriter.Write(cols); err != nil {
			return fmt.Errorf("error writing output header: %w", err)
		}
	}
	if !asCSV && !asTSV {
		if _, err := file.WriteString("["); err != nil {
			return fmt.Errorf("error writing output: %w", err)
		}
	}
	first := true
	for rows.Next() {
		rowMap := ScanRowMap(rows, cols)
		if asCSV {
			var rowVals []string
			for _, colName := range cols {
				val := rowMap[colName]
				switch v := val.(type) {
				case nil:
					rowVals = append(rowVals, "")
				case string:
					rowVals = append(rowVals, v)
				case []byte:
					rowVals = append(rowVals, string(v))
				default:
					rowVals = append(rowVals, fmt.Sprintf("%v", v))
				}
			}
			if err := csvWriter.Write(rowVals); err != nil {
				return fmt.Errorf("error writing CSV/TSV row: %w", err)
			}
		} else if asTSV {
			var rowVals []string
			for _, colName := range cols {
				val := rowMap[colName]
				switch v := val.(type) {
				case nil:
					rowVals = append(rowVals, "")
				case string:
					rowVals = append(rowVals, v)
				case []byte:
					rowVals = append(rowVals, string(v))
				default:
					rowVals = append(rowVals, fmt.Sprintf("%v", v))
				}
			}
			if err := csvWriter.Write(rowVals); err != nil {
				return fmt.Errorf("error writing CSV/TSV row: %w", err)
			}
		} else {
			if !first {
				if _, err := file.WriteString(","); err != nil {
					return fmt.Errorf("error writing JSON output: %w", err)
				}
			}
			first = false
			jsonBytes, err := json.Marshal(rowMap)
			if err != nil {
				return fmt.Errorf("error encoding JSON row: %w", err)
			}
			if _, err := file.Write(jsonBytes); err != nil {
				return fmt.Errorf("error writing JSON output: %w", err)
			}
		}
		rowCount++
		if rowCount%1000 == 0 {
			fmt.Printf("\rDownloaded %d rows...", rowCount)
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("row error: %w", err)
	}
	if asCSV || asTSV {
		csvWriter.Flush()
		if err := csvWriter.Error(); err != nil {
			return fmt.Errorf("error flushing output: %w", err)
		}
	}
	if !asCSV && !asTSV {
		if _, err := file.WriteString("]"); err != nil {
			return fmt.Errorf("error writing JSON output: %w", err)
		}
	}
	fmt.Printf("\rTotal rows downloaded: %d\n", rowCount)
	elapsed := time.Since(start)
	fmt.Printf("Table '%s' data written to %s in %s\n", table, filename, elapsed)
	return nil
}

// WriteFileOutputRows is a wrapper for WriteFileOutput that accepts Rows interface
func WriteFileOutputRows(rows Rows, cols []string, table string, asTSV, asCSV bool, start time.Time) error {
	sqlRows, ok := rows.(*sql.Rows)
	if !ok {
		return fmt.Errorf("WriteFileOutput requires *sql.Rows")
	}
	return WriteFileOutput(sqlRows, cols, table, asTSV, asCSV, start)
}

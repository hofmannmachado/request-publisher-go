package db

import (
	"fmt"
	"strings"
	"time"
)

// DateOnly representa uma data sem componente de hora.
// Ele faz marshal/unmarshal no formato "YYYY-MM-DD".
type DateOnly struct {
	time.Time
}

const dateLayout = "2006-01-02"

// MarshalJSON converte DateOnly -> "YYYY-MM-DD"
func (d DateOnly) MarshalJSON() ([]byte, error) {
	s := fmt.Sprintf("\"%s\"", d.Format(dateLayout))
	return []byte(s), nil
}

// UnmarshalJSON converte "YYYY-MM-DD" -> DateOnly
func (d *DateOnly) UnmarshalJSON(b []byte) error {
	s := strings.Trim(string(b), "\"")
	if s == "" || s == "null" {
		return nil
	}

	t, err := time.Parse(dateLayout, s)
	if err != nil {
		return err
	}
	d.Time = t
	return nil
}

// NewDateOnly cria uma data truncada (sem hora)
func NewDateOnly(t time.Time) DateOnly {
	return DateOnly{Time: t.Truncate(24 * time.Hour)}
}

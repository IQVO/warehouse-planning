package kafka

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"

	ce "github.com/cloudevents/sdk-go/v2/event"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/claudioed/warehouse-planning/internal/adapters/kafka/cloudevents"
)

// Decode, envelope and database error texts quote the payload (the SDK's
// DataAs prints all of it), so they are described here before they reach a
// log line, a span or a dead-letter header.

// decodeError is a value-free description of a payload that did not decode.
type decodeError string

func (e decodeError) Error() string { return string(e) }

// safeDataAs is e.DataAs with an error that names only the field and JSON kind.
func safeDataAs(e interface{ DataAs(any) error }) func(any) error {
	return func(dst any) error {
		err := e.DataAs(dst)
		if err == nil {
			return nil
		}
		if evt, ok := e.(ce.Event); ok {
			return describeDecode(evt.Data(), dst)
		}
		return decodeError("payload does not match the schema")
	}
}

func describeDecode(data []byte, dst any) error {
	err := json.Unmarshal(data, reflect.New(reflect.TypeOf(dst).Elem()).Interface())
	var (
		typeErr   *json.UnmarshalTypeError
		syntaxErr *json.SyntaxError
		timeErr   *time.ParseError
	)
	switch {
	case errors.As(err, &typeErr):
		// Value is e.g. "number 1e999": keep the kind only.
		kind, _, _ := strings.Cut(typeErr.Value, " ")
		return decodeError(fmt.Sprintf("field %q: unexpected JSON %s", typeErr.Field, kind))
	case errors.As(err, &syntaxErr):
		return decodeError("payload is not valid JSON")
	case errors.As(err, &timeErr):
		return decodeError("payload carries an invalid timestamp")
	default:
		return decodeError("payload does not match the schema")
	}
}

// describeErr is err as it may be logged or set on a span.
func describeErr(err error) string {
	var (
		pgErr   *pgconn.PgError
		timeErr *time.ParseError
	)
	switch {
	case err == nil:
		return ""
	case errors.Is(err, cloudevents.ErrNotCloudEvent):
		return "not a CloudEvents 1.0 event"
	case errors.As(err, &pgErr):
		return "postgres error SQLSTATE " + sanitizeLog(pgErr.Code)
	case errors.As(err, &timeErr):
		return "invalid timestamp"
	default:
		return sanitizeErr(err)
	}
}

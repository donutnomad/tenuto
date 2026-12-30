package jsonnumber

import (
	"encoding/json"
	"io"
	"time"
)

type event struct {
	ID      int64
	At      time.Time
	Raw     json.RawMessage
	Skipped any `json:"-"`
	hidden  any
	Next    *event
}

type config struct {
	Name  string
	Inner struct{ Values []map[string]any }
}

func decode[T any](data []byte, r io.Reader, out any) {
	var m map[string]any
	json.Unmarshal(data, &m) // want `any`
	var c config
	json.Unmarshal(data, &c)      // want `的字段 Inner.Values 是 any`
	json.Unmarshal(data, out)     // want `any`
	json.NewDecoder(r).Decode(&m) // want `any`

	var e event
	json.Unmarshal(data, &e)
	json.NewDecoder(r).Decode(&e)
	var generic T
	json.Unmarshal(data, &generic)
	var names map[string]string
	json.Unmarshal(data, &names)
}

func exact(r io.Reader) {
	var m map[string]any
	decoder := json.NewDecoder(r)
	decoder.UseNumber()
	decoder.Decode(&m)
}

package httpapi

import (
	"net/http"
	"testing"
)

func TestDefaultColumnsReturnQuantityLimitAndLaboratory(t *testing.T) {
	cfg := defaultConfig(t)
	for _, tt := range []struct {
		name string
		row  string
		want map[string]any
	}{
		{
			name: "values retain their upstream types",
			row:  `{"id":7,"cod_auf":"1957","cantidad_tope":"30","laboratorio":"LABORATORIO A","laboratorio_codigo":"007","precio_final":11.5,"interno":"hidden"}`,
			want: map[string]any{"cantidad_tope": "30", "laboratorio": "LABORATORIO A", "laboratorio_codigo": "007"},
		},
		{
			name: "null values remain null",
			row:  `{"id":7,"cod_auf":"1957","cantidad_tope":null,"laboratorio":null,"laboratorio_codigo":null}`,
			want: map[string]any{"cantidad_tope": nil, "laboratorio": nil, "laboratorio_codigo": nil},
		},
		{
			name: "old rows do not invent values",
			row:  `{"id":7,"cod_auf":"1957"}`,
			want: map[string]any{},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newEnv(t, envOpts{fields: cfg.HTTP.Fields, priceFields: cfg.HTTP.PriceFields, indexFields: cfg.IndexFields, searchFields: []string{"laboratorio"}})
			e.publish(t, "v1", tt.row)
			e.fs.ids = []string{"7"}
			paths := []string{"/v1/productos/7", "/v1/productos?limit=5", "/v1/productos?cod_auf=1957"}
			if tt.want["laboratorio"] != nil {
				paths = append(paths, "/v1/productos?q=laboratorio")
			}
			for _, key := range []string{keyFull, keyNoCost} {
				for _, path := range paths {
					for _, version := range []string{"", "v1"} {
						url := path
						if version != "" {
							url += "&version=" + version
							if path == "/v1/productos/7" {
								url = path + "?version=" + version
							}
						}
						code, body := e.get(t, url, key)
						if code != http.StatusOK {
							t.Fatalf("%s: status %d: %v", url, code, body)
						}
						row := body
						if _, list := body["productos"]; list {
							if len(items(body)) != 1 {
								t.Fatalf("%s: expected one row: %v", url, body)
							}
							row = items(body)[0]
						}
						for _, field := range []string{"cantidad_tope", "laboratorio", "laboratorio_codigo"} {
							got, exists := row[field]
							want, present := tt.want[field]
							if exists != present || got != want {
								t.Errorf("%s: %s = %v (present %v), want %v (present %v)", url, field, got, exists, want, present)
							}
						}
						if _, exists := row["interno"]; exists {
							t.Errorf("%s: a non-allowlisted field was returned", url)
						}
						if key == keyNoCost {
							if _, exists := row["precio_final"]; exists {
								t.Errorf("%s: a restricted consumer received a price", url)
							}
						}
					}
				}
			}
		})
	}
}

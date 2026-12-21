package httpapi

import (
	"fmt"
	"net/http"
	"testing"
)

func TestDefaultColumnsDeliverQuantityLimitAndLaboratoryChanges(t *testing.T) {
	cfg := defaultConfig(t)
	for _, field := range []string{"cantidad_tope", "laboratorio", "laboratorio_codigo"} {
		t.Run(field, func(t *testing.T) {
			e := newEnv(t, envOpts{fields: cfg.HTTP.Fields, priceFields: cfg.HTTP.PriceFields})
			e.publish(t, "v1", fmt.Sprintf(`{"id":7,%q:"old","precio_final":11.5,"interno":"hidden"}`, field))
			_, version := e.get(t, "/v1/version", keyFull)
			cursor := version["ultimo_cambio"].(string)
			e.publish(t, "v2", fmt.Sprintf(`{"id":7,%q:"new","precio_final":11.5,"interno":"hidden"}`, field))

			for _, key := range []string{keyFull, keyNoCost} {
				code, body := e.get(t, "/v1/cambios?desde="+cursor, key)
				if code != http.StatusOK {
					t.Fatalf("changes: status %d: %v", code, body)
				}
				got := events(body)
				if len(got) != 1 || got[0]["tipo"] != "modificado" {
					t.Fatalf("an update to %s must be delivered: %v", field, body)
				}
				fields, ok := got[0]["campos"].([]any)
				if !ok || len(fields) != 1 || fields[0] != field {
					t.Errorf("campos = %v, want [%s]", got[0]["campos"], field)
				}
				for _, state := range []struct{ name, want string }{{"antes", "old"}, {"fila", "new"}} {
					row, ok := got[0][state.name].(map[string]any)
					if !ok || row[field] != state.want {
						t.Fatalf("%s = %v, want %s = %s", state.name, got[0][state.name], field, state.want)
					}
					if _, exists := row["interno"]; exists {
						t.Errorf("%s: non-allowlisted field was returned", state.name)
					}
					if key == keyNoCost {
						if _, exists := row["precio_final"]; exists {
							t.Errorf("%s: restricted consumer received a price", state.name)
						}
					}
				}
			}
		})
	}
}

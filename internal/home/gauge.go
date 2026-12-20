package home

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"math"
	"strconv"
)

// Decode only the OTLP/HTTP JSON gauge shape. Metadata is bounded by the
// request budget and discarded here. It cannot create a label or a series.
type exportRequest struct {
	Resources []struct {
		Resource jsontext.Value `json:"resource"`
		Schema   jsontext.Value `json:"schemaUrl"`
		Scopes   []struct {
			Scope   jsontext.Value `json:"scope"`
			Schema  jsontext.Value `json:"schemaUrl"`
			Metrics []struct {
				Name        string         `json:"name"`
				Unit        string         `json:"unit"`
				Description jsontext.Value `json:"description"`
				Metadata    jsontext.Value `json:"metadata"`
				Gauge       struct {
					Points []numberPoint `json:"dataPoints"`
				} `json:"gauge"`
			} `json:"metrics"`
		} `json:"scopeMetrics"`
	} `json:"resourceMetrics"`
}

type numberPoint struct {
	Attributes jsontext.Value `json:"attributes"`
	Exemplars  jsontext.Value `json:"exemplars"`
	Start      jsontext.Value `json:"startTimeUnixNano"`
	Timestamp  jsontext.Value `json:"timeUnixNano"`
	Flags      uint32         `json:"flags"`
	AsInt      jsontext.Value `json:"asInt"`
	AsDouble   jsontext.Value `json:"asDouble"`
}

func (p numberPoint) number() (float64, bool) {
	if (p.AsInt == nil) == (p.AsDouble == nil) || p.Flags != 0 {
		return 0, false
	}
	var n float64
	if p.AsInt != nil {
		var s string
		if json.Unmarshal(p.AsInt, &s) != nil {
			return 0, false
		}
		i, err := strconv.ParseInt(s, 10, 64)
		if err != nil || strconv.FormatInt(i, 10) != s {
			return 0, false
		}
		n = float64(i)
	} else if p.AsDouble.Kind() != '0' || json.Unmarshal(p.AsDouble, &n) != nil {
		return 0, false
	}
	return n, !math.IsNaN(n) && math.Abs(n) <= 1e15
}

// Validate the whole batch before handing any points to storage. The return
// reason is a fixed category and never includes input or raw decoder errors.
func decodePoints(data []byte, units map[string]string, max int) ([]Point, string) {
	var msg exportRequest
	if json.Unmarshal(data, &msg, json.RejectUnknownMembers(true)) != nil || len(msg.Resources) == 0 {
		return nil, "format"
	}
	points := make([]Point, 0, min(max, 32))
	for _, resource := range msg.Resources {
		if len(resource.Scopes) == 0 {
			return nil, "format"
		}
		for _, scope := range resource.Scopes {
			if len(scope.Metrics) == 0 {
				return nil, "format"
			}
			for _, m := range scope.Metrics {
				if unit, ok := units[m.Name]; !ok || m.Unit != unit {
					return nil, "policy"
				}
				if len(m.Gauge.Points) == 0 {
					return nil, "format"
				}
				if len(m.Gauge.Points) > max-len(points) {
					return nil, "batch"
				}
				for _, p := range m.Gauge.Points {
					v, ok := p.number()
					if !ok {
						return nil, "format"
					}
					points = append(points, Point{m.Name, v})
				}
			}
		}
	}
	return points, ""
}

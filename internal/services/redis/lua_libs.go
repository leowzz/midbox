package redis

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"strings"

	lua "github.com/yuin/gopher-lua"
)

type cjsonNullType struct{}

var cjsonNullSentinel = &cjsonNullType{}

// --- cjson module ---

func (le *luaEngine) registerCJSONLib(L *lua.LState) {
	nullUD := L.NewUserData()
	nullUD.Value = cjsonNullSentinel

	mod := L.NewTable()
	mod.RawSetString("null", nullUD)
	L.SetFuncs(mod, map[string]lua.LGFunction{
		"encode": func(L *lua.LState) int {
			val := L.CheckAny(1)
			goVal, err := luaToGoJSON(val, 0)
			if err != nil {
				L.RaiseError("cjson.encode: %v", err)
				return 0
			}
			b, err := json.Marshal(goVal)
			if err != nil {
				L.RaiseError("cjson.encode: %v", err)
				return 0
			}
			L.Push(lua.LString(b))
			return 1
		},
		"decode": func(L *lua.LState) int {
			raw := L.CheckString(1)
			var parsed any
			dec := json.NewDecoder(strings.NewReader(raw))
			dec.UseNumber()
			if err := dec.Decode(&parsed); err != nil {
				L.RaiseError("cjson.decode: %v", err)
				return 0
			}
			L.Push(goJSONToLua(L, parsed, nullUD))
			return 1
		},
	})
	L.SetGlobal("cjson", mod)
}

func luaToGoJSON(v lua.LValue, depth int) (any, error) {
	if depth > 64 {
		return nil, errors.New("maximum nesting depth exceeded")
	}
	switch val := v.(type) {
	case *lua.LNilType:
		return nil, nil
	case lua.LBool:
		return bool(val), nil
	case lua.LNumber:
		f := float64(val)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return nil, errors.New("cannot serialise NaN or Infinity")
		}
		return f, nil
	case lua.LString:
		return string(val), nil
	case *lua.LUserData:
		if val.Value == cjsonNullSentinel {
			return nil, nil
		}
		return nil, errors.New("cannot serialise userdata")
	case *lua.LTable:
		maxIdx := 0
		count := 0
		isArray := true
		val.ForEach(func(k, _ lua.LValue) {
			count++
			if !isArray {
				return
			}
			num, ok := k.(lua.LNumber)
			if !ok {
				isArray = false
				return
			}
			f := float64(num)
			if f < 1 || f != math.Trunc(f) || f > math.MaxInt32 {
				isArray = false
				return
			}
			idx := int(f)
			if idx > maxIdx {
				maxIdx = idx
			}
		})
		if count == 0 {
			// Empty table encodes as JSON object {} in Redis cjson.
			return map[string]any{}, nil
		}
		if isArray && maxIdx == count {
			arr := make([]any, count)
			for i := 1; i <= count; i++ {
				item, err := luaToGoJSON(val.RawGetInt(i), depth+1)
				if err != nil {
					return nil, err
				}
				arr[i-1] = item
			}
			return arr, nil
		}
		obj := make(map[string]any, count)
		var convErr error
		val.ForEach(func(k, elem lua.LValue) {
			if convErr != nil {
				return
			}
			var keyStr string
			switch kt := k.(type) {
			case lua.LString:
				keyStr = string(kt)
			case lua.LNumber:
				keyStr = kt.String()
			default:
				convErr = errors.New("table key must be string or number")
				return
			}
			item, err := luaToGoJSON(elem, depth+1)
			if err != nil {
				convErr = err
				return
			}
			obj[keyStr] = item
		})
		if convErr != nil {
			return nil, convErr
		}
		return obj, nil
	default:
		return nil, fmt.Errorf("cannot serialise type %s", v.Type().String())
	}
}

func goJSONToLua(L *lua.LState, v any, nullUD *lua.LUserData) lua.LValue {
	switch val := v.(type) {
	case nil:
		return nullUD
	case bool:
		return lua.LBool(val)
	case json.Number:
		f, _ := val.Float64()
		return lua.LNumber(f)
	case float64:
		return lua.LNumber(val)
	case string:
		return lua.LString(val)
	case []any:
		tbl := L.NewTable()
		for i, item := range val {
			tbl.RawSetInt(i+1, goJSONToLua(L, item, nullUD))
		}
		return tbl
	case map[string]any:
		tbl := L.NewTable()
		for k, item := range val {
			tbl.RawSetString(k, goJSONToLua(L, item, nullUD))
		}
		return tbl
	default:
		return lua.LNil
	}
}

// --- LuaBitOp (bit) module ---

func (le *luaEngine) registerBitLib(L *lua.LState) {
	toInt32 := func(v lua.LNumber) int32 {
		return int32(int64(float64(v)))
	}
	mod := L.NewTable()
	L.SetFuncs(mod, map[string]lua.LGFunction{
		"tobit": func(L *lua.LState) int {
			L.Push(lua.LNumber(toInt32(L.CheckNumber(1))))
			return 1
		},
		"bnot": func(L *lua.LState) int {
			L.Push(lua.LNumber(^toInt32(L.CheckNumber(1))))
			return 1
		},
		"band": func(L *lua.LState) int {
			res := toInt32(L.CheckNumber(1))
			for i := 2; i <= L.GetTop(); i++ {
				res &= toInt32(L.CheckNumber(i))
			}
			L.Push(lua.LNumber(res))
			return 1
		},
		"bor": func(L *lua.LState) int {
			res := toInt32(L.CheckNumber(1))
			for i := 2; i <= L.GetTop(); i++ {
				res |= toInt32(L.CheckNumber(i))
			}
			L.Push(lua.LNumber(res))
			return 1
		},
		"bxor": func(L *lua.LState) int {
			res := toInt32(L.CheckNumber(1))
			for i := 2; i <= L.GetTop(); i++ {
				res ^= toInt32(L.CheckNumber(i))
			}
			L.Push(lua.LNumber(res))
			return 1
		},
		"lshift": func(L *lua.LState) int {
			x := uint32(toInt32(L.CheckNumber(1)))
			n := uint(toInt32(L.CheckNumber(2))) & 31
			L.Push(lua.LNumber(int32(x << n)))
			return 1
		},
		"rshift": func(L *lua.LState) int {
			x := uint32(toInt32(L.CheckNumber(1)))
			n := uint(toInt32(L.CheckNumber(2))) & 31
			L.Push(lua.LNumber(int32(x >> n)))
			return 1
		},
		"arshift": func(L *lua.LState) int {
			x := toInt32(L.CheckNumber(1))
			n := uint(toInt32(L.CheckNumber(2))) & 31
			L.Push(lua.LNumber(x >> n))
			return 1
		},
		"rol": func(L *lua.LState) int {
			x := uint32(toInt32(L.CheckNumber(1)))
			n := int(toInt32(L.CheckNumber(2))) & 31
			L.Push(lua.LNumber(int32(bits.RotateLeft32(x, n))))
			return 1
		},
		"ror": func(L *lua.LState) int {
			x := uint32(toInt32(L.CheckNumber(1)))
			n := int(toInt32(L.CheckNumber(2))) & 31
			L.Push(lua.LNumber(int32(bits.RotateLeft32(x, -n))))
			return 1
		},
		"bswap": func(L *lua.LState) int {
			x := uint32(toInt32(L.CheckNumber(1)))
			L.Push(lua.LNumber(int32(bits.ReverseBytes32(x))))
			return 1
		},
		"tohex": func(L *lua.LState) int {
			x := uint32(toInt32(L.CheckNumber(1)))
			n := 8
			if L.GetTop() >= 2 {
				n = int(toInt32(L.CheckNumber(2)))
			}
			upper := false
			if n < 0 {
				upper = true
				n = -n
			}
			if n < 1 {
				n = 1
			}
			if n > 8 {
				n = 8
			}
			format := fmt.Sprintf("%%0%dx", n)
			if upper {
				format = fmt.Sprintf("%%0%dX", n)
			}
			s := fmt.Sprintf(format, x)
			if len(s) > n {
				s = s[len(s)-n:]
			}
			L.Push(lua.LString(s))
			return 1
		},
	})
	L.SetGlobal("bit", mod)
}

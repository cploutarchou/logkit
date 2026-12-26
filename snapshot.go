package logkit

import (
	"reflect"
	"time"
	"unsafe"
)

// snapshot copies the maps and slices in a field, so that the caller can change the originals
// while the entry is still in use. It doesn't look inside pointers and structs.
func snapshot(field any) any {
	switch field.(type) {
	case nil, string, bool, int, int64, uint64, float64, time.Time, time.Duration:
		return field // the most common types have nothing to copy
	}
	v := reflect.ValueOf(field)
	if v.Kind() != reflect.Map && v.Kind() != reflect.Slice {
		return field
	}
	return copies{}.of(v).Interface()
}

// copies remembers what is copied already. Without that, copying would never end for maps and
// slices that contain themselves.
type copies map[original]reflect.Value

type original struct {
	typ  reflect.Type
	data unsafe.Pointer
	len  int
}

func (done copies) of(v reflect.Value) reflect.Value {
	switch v.Kind() {
	case reflect.Interface:
		if v.IsNil() {
			return v
		}
		return done.of(v.Elem())
	case reflect.Map, reflect.Slice:
		if v.IsNil() {
			return v
		}
	default:
		return v
	}

	key := original{v.Type(), v.UnsafePointer(), v.Len()}
	if out, ok := done[key]; ok {
		return out
	}
	if v.Kind() == reflect.Map {
		out := reflect.MakeMapWithSize(v.Type(), v.Len())
		done[key] = out
		for it := v.MapRange(); it.Next(); {
			out.SetMapIndex(it.Key(), done.of(it.Value()))
		}
		return out
	}
	out := reflect.MakeSlice(v.Type(), v.Len(), v.Len())
	done[key] = out
	switch v.Type().Elem().Kind() {
	case reflect.Interface, reflect.Map, reflect.Slice:
		for i := 0; i < v.Len(); i++ {
			out.Index(i).Set(done.of(v.Index(i)))
		}
	default:
		reflect.Copy(out, v)
	}
	return out
}

// detached returns a copy of the entry that stays the same when the caller changes the fields.
func (e *Entry) detached() *Entry {
	own := *e
	own.Fields = make(Fields, len(e.Fields))
	for name, v := range e.Fields {
		own.Fields[name] = snapshot(v)
	}
	return &own
}

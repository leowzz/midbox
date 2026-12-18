package otlp

// ringBuf is a bounded O(1) circular ring buffer with lazy backing allocation
// capped at maxCap. Elements are logically ordered oldest (index 0) to newest (index Len()-1).
type ringBuf[T any] struct {
	buf    []T
	head   int
	count  int
	maxCap int
}

func newRingBuf[T any](maxCap int) ringBuf[T] {
	if maxCap < 1 {
		maxCap = 1
	}
	return ringBuf[T]{maxCap: maxCap}
}

// Len returns the number of elements currently stored in the ring.
func (r *ringBuf[T]) Len() int {
	return r.count
}

// Cap returns the configured maximum capacity of the ring.
func (r *ringBuf[T]) Cap() int {
	return r.maxCap
}

// At returns the element at logical index i (0 = oldest, Len()-1 = newest).
func (r *ringBuf[T]) At(i int) T {
	return r.buf[(r.head+i)%len(r.buf)]
}

// PtrAt returns a pointer to the element at logical index i (0 = oldest, Len()-1 = newest).
// The pointer is valid only until the next mutating call on r.
func (r *ringBuf[T]) PtrAt(i int) *T {
	return &r.buf[(r.head+i)%len(r.buf)]
}

// Push appends v to the back of the ring in O(1) time (amortized during lazy growth,
// strict O(1) with zero allocations once backing slice reaches maxCap).
// When the ring is already full, it overwrites and returns the evicted oldest element.
func (r *ringBuf[T]) Push(v T) (evicted T, ok bool) {
	if r.count == r.maxCap {
		// Full ring: O(1) overwrite at head and advance head.
		evicted = r.buf[r.head]
		r.buf[r.head] = v
		r.head++
		if r.head == len(r.buf) {
			r.head = 0
		}
		return evicted, true
	}

	if r.count == len(r.buf) {
		r.grow()
	}
	idx := r.head + r.count
	if idx >= len(r.buf) {
		idx -= len(r.buf)
	}
	r.buf[idx] = v
	r.count++
	return evicted, false
}

func (r *ringBuf[T]) grow() {
	newCap := len(r.buf) * 2
	if newCap == 0 {
		newCap = 64
	}
	if newCap > r.maxCap {
		newCap = r.maxCap
	}
	nb := make([]T, newCap)
	if r.count > 0 {
		first := min(r.count, len(r.buf)-r.head)
		copy(nb, r.buf[r.head:r.head+first])
		if first < r.count {
			copy(nb[first:], r.buf[:r.count-first])
		}
	}
	r.buf = nb
	r.head = 0
}

// PopFront removes and returns the oldest element in O(1) time, zeroing the
// vacated slot so GC can reclaim pointer references.
func (r *ringBuf[T]) PopFront() (T, bool) {
	var zero T
	if r.count == 0 {
		return zero, false
	}
	v := r.buf[r.head]
	r.buf[r.head] = zero
	r.head++
	if r.head == len(r.buf) {
		r.head = 0
	}
	r.count--
	if r.count == 0 {
		r.head = 0
		if len(r.buf) >= 4096 {
			r.buf = nil
		}
	} else {
		r.maybeShrink()
	}
	return v, true
}

func (r *ringBuf[T]) maybeShrink() {
	if len(r.buf) < 4096 || r.count*4 > len(r.buf) {
		return
	}
	newCap := len(r.buf) / 2
	if newCap < 1024 {
		newCap = 1024
	}
	nb := make([]T, newCap)
	first := min(r.count, len(r.buf)-r.head)
	copy(nb, r.buf[r.head:r.head+first])
	if first < r.count {
		copy(nb[first:], r.buf[:r.count-first])
	}
	r.buf = nb
	r.head = 0
}

// Snapshot returns a contiguous copy of all elements ordered oldest to newest.
func (r *ringBuf[T]) Snapshot() []T {
	if r.count == 0 {
		return nil
	}
	out := make([]T, r.count)
	first := min(r.count, len(r.buf)-r.head)
	copy(out, r.buf[r.head:r.head+first])
	if first < r.count {
		copy(out[first:], r.buf[:r.count-first])
	}
	return out
}

// Compact removes elements for which keep returns false, invoking onRemove for
// each dropped element and zeroing vacated slots. Order of kept elements is preserved.
func (r *ringBuf[T]) Compact(keep func(T) bool, onRemove func(T)) int {
	if r.count == 0 {
		return 0
	}
	n := len(r.buf)
	kept := 0
	removed := 0
	for i := 0; i < r.count; i++ {
		readIdx := r.head + i
		if readIdx >= n {
			readIdx -= n
		}
		v := r.buf[readIdx]
		if keep(v) {
			if kept != i {
				writeIdx := r.head + kept
				if writeIdx >= n {
					writeIdx -= n
				}
				r.buf[writeIdx] = v
			}
			kept++
		} else {
			if onRemove != nil {
				onRemove(v)
			}
			removed++
		}
	}
	if removed > 0 {
		var zero T
		for i := kept; i < r.count; i++ {
			idx := r.head + i
			if idx >= n {
				idx -= n
			}
			r.buf[idx] = zero
		}
		r.count = kept
		if r.count == 0 {
			r.head = 0
			if len(r.buf) >= 4096 {
				r.buf = nil
			}
		} else {
			r.maybeShrink()
		}
	}
	return removed
}

// Clear resets the ring to empty and releases the backing slice for GC.
func (r *ringBuf[T]) Clear() {
	r.buf = nil
	r.head = 0
	r.count = 0
}

// ptrQueue is a lightweight head-tracked FIFO queue for secondary indexes
// (spansByTrace and metricsByName). Typical FIFO evictions pop the front in O(1),
// compacting the backing slice only when head >= 64 and head*2 >= len(buf).
type ptrQueue[T comparable] struct {
	buf  []T
	head int
}

// Len returns the number of active elements in the queue.
func (q *ptrQueue[T]) Len() int {
	if q == nil {
		return 0
	}
	return len(q.buf) - q.head
}

// Push appends v to the tail of the queue.
func (q *ptrQueue[T]) Push(v T) {
	q.buf = append(q.buf, v)
}

// Front returns the oldest element without removing it.
func (q *ptrQueue[T]) Front() (T, bool) {
	var zero T
	if q == nil || q.head >= len(q.buf) {
		return zero, false
	}
	return q.buf[q.head], true
}

// PopFront removes and returns the oldest element in O(1) amortized time.
func (q *ptrQueue[T]) PopFront() (T, bool) {
	var zero T
	if q == nil || q.head >= len(q.buf) {
		return zero, false
	}
	v := q.buf[q.head]
	q.buf[q.head] = zero
	q.head++
	q.maybeCompact()
	return v, true
}

// Items returns a read-only slice view of active elements in FIFO order.
func (q *ptrQueue[T]) Items() []T {
	if q == nil || q.head >= len(q.buf) {
		return nil
	}
	return q.buf[q.head:]
}

// Remove deletes target from the queue. Fast path is O(1) when target is at the
// front (the common ring-eviction case); falls back safely to in-order shift removal
// for out-of-order evictions (e.g. TTL expiry of out-of-order records).
func (q *ptrQueue[T]) Remove(target T) bool {
	if q == nil || q.head >= len(q.buf) {
		return false
	}
	if q.buf[q.head] == target {
		var zero T
		q.buf[q.head] = zero
		q.head++
		q.maybeCompact()
		return true
	}
	for i := q.head + 1; i < len(q.buf); i++ {
		if q.buf[i] == target {
			copy(q.buf[i:], q.buf[i+1:])
			var zero T
			q.buf[len(q.buf)-1] = zero
			q.buf = q.buf[:len(q.buf)-1]
			q.maybeCompact()
			return true
		}
	}
	return false
}

func (q *ptrQueue[T]) maybeCompact() {
	if q.head == len(q.buf) {
		q.buf = q.buf[:0]
		q.head = 0
		return
	}
	if q.head >= 64 && q.head*2 >= len(q.buf) {
		rem := len(q.buf) - q.head
		copy(q.buf, q.buf[q.head:])
		var zero T
		for i := rem; i < len(q.buf); i++ {
			q.buf[i] = zero
		}
		q.buf = q.buf[:rem]
		q.head = 0
	}
}

// ringQueue is a growable circular FIFO queue for secondary indexes (e.g. metricsByName).
// Unlike a linear head-tracked slice, wrap-around avoids 2x slack and copy-compaction
// overhead under steady-state ring evictions.
type ringQueue[T any] struct {
	buf   []T
	head  int
	count int
}

// Len returns the number of active elements in the queue.
func (q *ringQueue[T]) Len() int {
	if q == nil {
		return 0
	}
	return q.count
}

// Push appends v to the tail of the circular queue.
func (q *ringQueue[T]) Push(v T) {
	if q.count == len(q.buf) {
		q.grow()
	}
	idx := q.head + q.count
	if idx >= len(q.buf) {
		idx -= len(q.buf)
	}
	q.buf[idx] = v
	q.count++
}

func (q *ringQueue[T]) grow() {
	n := len(q.buf)
	var newCap int
	switch {
	case n == 0:
		newCap = 8
	case n < 1024:
		newCap = n * 2
	default:
		// 1.5x growth for large series limits average slack to ~20% instead of ~33-50%.
		newCap = n + n/2
	}
	nb := make([]T, newCap)
	if q.count > 0 {
		first := min(q.count, n-q.head)
		copy(nb, q.buf[q.head:q.head+first])
		if first < q.count {
			copy(nb[first:], q.buf[:q.count-first])
		}
	}
	q.buf = nb
	q.head = 0
}

// Front returns the oldest element in O(1) time.
func (q *ringQueue[T]) Front() (T, bool) {
	var zero T
	if q == nil || q.count == 0 {
		return zero, false
	}
	return q.buf[q.head], true
}

// At returns the element at logical index i (0 = oldest, Len()-1 = newest).
func (q *ringQueue[T]) At(i int) T {
	return q.buf[(q.head+i)%len(q.buf)]
}

// PopFront removes and returns the oldest element in O(1) time.
func (q *ringQueue[T]) PopFront() (T, bool) {
	var zero T
	if q == nil || q.count == 0 {
		return zero, false
	}
	v := q.buf[q.head]
	q.buf[q.head] = zero
	q.head++
	if q.head == len(q.buf) {
		q.head = 0
	}
	q.count--
	if q.count == 0 {
		q.head = 0
		if len(q.buf) >= 256 {
			q.buf = nil
		}
	} else {
		q.maybeShrink()
	}
	return v, true
}

// Compact retains elements satisfying keep in FIFO order and returns the number removed.
func (q *ringQueue[T]) Compact(keep func(i int, v T) bool) int {
	if q == nil || q.count == 0 {
		return 0
	}
	n := len(q.buf)
	kept := 0
	removed := 0
	for i := 0; i < q.count; i++ {
		readIdx := q.head + i
		if readIdx >= n {
			readIdx -= n
		}
		v := q.buf[readIdx]
		if keep(i, v) {
			if kept != i {
				writeIdx := q.head + kept
				if writeIdx >= n {
					writeIdx -= n
				}
				q.buf[writeIdx] = v
			}
			kept++
		} else {
			removed++
		}
	}
	if removed > 0 {
		var zero T
		for i := kept; i < q.count; i++ {
			idx := q.head + i
			if idx >= n {
				idx -= n
			}
			q.buf[idx] = zero
		}
		q.count = kept
		if q.count == 0 {
			q.head = 0
			if len(q.buf) >= 256 {
				q.buf = nil
			}
		} else {
			q.maybeShrink()
		}
	}
	return removed
}

// Segments returns up to two contiguous slices covering all active elements in FIFO order.
func (q *ringQueue[T]) Segments() (first, second []T) {
	if q == nil || q.count == 0 {
		return nil, nil
	}
	n := min(q.count, len(q.buf)-q.head)
	first = q.buf[q.head : q.head+n]
	if n < q.count {
		second = q.buf[:q.count-n]
	}
	return first, second
}

// RemoveMatch deletes the first element satisfying eq. Fast path is O(1) with zero
// copies when the target is at the head (the common ring-eviction case).
func (q *ringQueue[T]) RemoveMatch(eq func(T) bool) bool {
	if q == nil || q.count == 0 {
		return false
	}
	n := len(q.buf)
	if eq(q.buf[q.head]) {
		var zero T
		q.buf[q.head] = zero
		q.head++
		if q.head == n {
			q.head = 0
		}
		q.count--
		if q.count == 0 {
			q.head = 0
		} else {
			q.maybeShrink()
		}
		return true
	}
	for i := 1; i < q.count; i++ {
		idx := q.head + i
		if idx >= n {
			idx -= n
		}
		if eq(q.buf[idx]) {
			// Shift logical [i+1 .. count-1] down by 1 to preserve FIFO order.
			for j := i; j < q.count-1; j++ {
				dst := q.head + j
				if dst >= n {
					dst -= n
				}
				src := dst + 1
				if src == n {
					src = 0
				}
				q.buf[dst] = q.buf[src]
			}
			tail := q.head + q.count - 1
			if tail >= n {
				tail -= n
			}
			var zero T
			q.buf[tail] = zero
			q.count--
			q.maybeShrink()
			return true
		}
	}
	return false
}

func (q *ringQueue[T]) maybeShrink() {
	if len(q.buf) < 256 || q.count*4 > len(q.buf) {
		return
	}
	newCap := len(q.buf) / 2
	if newCap < 64 {
		newCap = 64
	}
	nb := make([]T, newCap)
	first := min(q.count, len(q.buf)-q.head)
	copy(nb, q.buf[q.head:q.head+first])
	if first < q.count {
		copy(nb[first:], q.buf[:q.count-first])
	}
	q.buf = nb
	q.head = 0
}

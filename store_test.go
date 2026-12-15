package memo

import (
	"math"
	"math/rand/v2"
	"runtime"
	"slices"
	"testing"
)

// model is a deliberately simple reference implementation of the eviction
// policies: a slice of keys ordered from next victim to newest, plus use
// counts and access order for LFU.
type model struct {
	policy   Policy
	capacity int
	order    []int          // LRU and FIFO: next victim first
	freq     map[int]int    // LFU
	lastUse  map[int]uint64 // LFU tie-break: older access is evicted first
	clock    uint64
	uses     int
}

func (m *model) has(k int) bool {
	_, ok := m.freq[k]
	return ok
}

func (m *model) age() {
	m.uses++
	if m.uses >= 128 && m.uses >= 8*len(m.freq) {
		for k, n := range m.freq {
			m.freq[k] = max(1, n/2)
		}
		m.uses = 0
	}
}

func (m *model) use(k int) {
	m.clock++
	m.freq[k]++
	m.lastUse[k] = m.clock
	m.age()
	if m.policy == LRU {
		i := slices.Index(m.order, k)
		m.order = append(slices.Delete(m.order, i, i+1), k)
	}
}

func (m *model) victim() int {
	if m.policy != LFU {
		return m.order[0]
	}
	best := -1
	for k := range m.freq {
		if best == -1 || m.freq[k] < m.freq[best] || (m.freq[k] == m.freq[best] && m.lastUse[k] < m.lastUse[best]) {
			best = k
		}
	}
	return best
}

func (m *model) remove(k int) {
	delete(m.freq, k)
	delete(m.lastUse, k)
	if i := slices.Index(m.order, k); i >= 0 {
		m.order = slices.Delete(m.order, i, i+1)
	}
}

func (m *model) put(k int) {
	if m.has(k) {
		if m.policy != FIFO {
			m.use(k)
		}
		return
	}
	for len(m.freq) >= m.capacity {
		m.remove(m.victim())
	}
	m.clock++
	m.freq[k], m.lastUse[k] = 1, m.clock
	m.age()
	m.order = append(m.order, k)
}

// TestStoreMatchesModel runs random operations against the store and the
// reference model and compares their contents after every step.
func TestStoreMatchesModel(t *testing.T) {
	for _, policy := range []Policy{LRU, LFU, FIFO} {
		t.Run(policy.String(), func(t *testing.T) {
			rng := rand.New(rand.NewPCG(1, uint64(policy)))
			s := newStore[int, int](policy, 8, 0)
			m := &model{policy: policy, capacity: 8, freq: map[int]int{}, lastUse: map[int]uint64{}}
			for step := range 20_000 {
				k := rng.IntN(20)
				switch op := rng.IntN(10); {
				case op < 5:
					s.put(k, k*10, 0, false, 0)
					m.put(k)
				case op < 8:
					if i, ok := s.lookup(k); ok {
						if s.nodes[i].value != k*10 {
							t.Fatalf("step %d: value of %d = %d", step, k, s.nodes[i].value)
						}
						s.touch(i)
					}
					if m.has(k) && m.policy != FIFO {
						m.use(k)
					}
				default:
					if s.remove(k) != m.has(k) {
						t.Fatalf("step %d: remove(%d) disagrees with the model", step, k)
					}
					m.remove(k)
				}
				if s.len() != len(m.freq) {
					t.Fatalf("step %d: len = %d, model %d", step, s.len(), len(m.freq))
				}
				for k := range m.freq {
					if _, ok := s.lookup(k); !ok {
						t.Fatalf("step %d: key %d missing from the store", step, k)
					}
				}
				if s.len() > 0 && s.nodes[s.victim()].key != m.victim() {
					t.Fatalf("step %d: victim = %d, model %d", step, s.nodes[s.victim()].key, m.victim())
				}
			}
		})
	}
}

func TestStoreReusesNodesAndDropsReferences(t *testing.T) {
	s := newStore[int, *int](LRU, 2, 0)
	v := new(42)
	s.put(1, v, 0, false, 0)
	s.put(2, v, 0, false, 0)
	s.put(3, v, 0, false, 0) // evicts 1
	if len(s.nodes) != 2 {
		t.Fatalf("nodes = %d, want 2: an evicted node must be reused", len(s.nodes))
	}
	s.remove(2)
	for _, i := range s.free {
		if s.nodes[i].value != nil {
			t.Fatal("a free node still references its value")
		}
	}
}

func TestStoreFrequencySaturates(t *testing.T) {
	s := newStore[int, int](LFU, 3, 0)
	s.put(1, 1, 0, false, 0)
	s.put(2, 2, 0, false, 0)
	s.put(3, 3, 0, false, 0)
	i, _ := s.lookup(1)
	s.nodes[i].freq = math.MaxUint32 - 1
	s.touch(i)
	s.touch(i) // would wrap around to 0
	if s.nodes[i].freq != math.MaxUint32 {
		t.Fatalf("freq = %d, want saturated", s.nodes[i].freq)
	}
	s.put(4, 4, 0, false, 0)
	if _, ok := s.lookup(1); !ok {
		t.Fatal("the hottest key was evicted")
	}
}

func TestStorePreallocatesLittle(t *testing.T) {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	s := newStore[int, *int](LRU, 10_000_000, 0)
	runtime.ReadMemStats(&after)
	if n := after.TotalAlloc - before.TotalAlloc; n > 1<<20 {
		t.Fatalf("an empty store with a large capacity allocated %d bytes", n)
	}
	v := new(1)
	for k := range 3 {
		s.put(k, v, 0, false, 0)
	}
	s.reset()
	if s.len() != 0 || len(s.nodes) != 0 || cap(s.nodes) == 0 || s.head != nilIndex || s.tail != nilIndex {
		t.Fatalf("reset left len %d, nodes %d (cap %d)", s.len(), len(s.nodes), cap(s.nodes))
	}
	if s.nodes[:cap(s.nodes)][0].value != nil {
		t.Fatal("reset kept a reference to a value")
	}
	s.put(7, v, 0, false, 0)
	if i, ok := s.lookup(7); !ok || i != 0 {
		t.Fatalf("lookup after reset = %d, %t", i, ok)
	}
}

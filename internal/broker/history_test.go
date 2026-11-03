package broker

import "testing"

func ids(ms []Message) []uint64 {
	out := make([]uint64, len(ms))
	for i, m := range ms {
		out[i] = m.ID
	}
	return out
}

func TestRing(t *testing.T) {
	cases := []struct {
		name string
		add  int
		want []uint64
	}{
		{"empty", 0, []uint64{}},
		{"partly filled", 2, []uint64{1, 2}},
		{"exactly full", 3, []uint64{1, 2, 3}},
		{"wrapped", 5, []uint64{3, 4, 5}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := newRing(3)
			for i := 1; i <= c.add; i++ {
				r.add(Message{ID: uint64(i)})
			}
			got := ids(r.snapshot())
			if len(got) != len(c.want) {
				t.Fatalf("got %v want %v", got, c.want)
			}
			for i := range got {
				if got[i] != c.want[i] {
					t.Fatalf("got %v want %v", got, c.want)
				}
			}
		})
	}
}

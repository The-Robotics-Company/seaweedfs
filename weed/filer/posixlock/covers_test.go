package posixlock

import (
	"math"
	"testing"
)

func TestCovers(t *testing.T) {
	w := func(start, end uint64) Range { return Range{Start: start, End: end, Type: Write, Sid: 1, Owner: 1} }
	r := func(start, end uint64) Range { return Range{Start: start, End: end, Type: Read, Sid: 1, Owner: 1} }
	cases := []struct {
		name string
		held []Range
		lk   Range
		want bool
	}{
		{"nothing held", nil, r(0, 9), false},
		{"write downgraded to read", []Range{w(0, 9)}, r(0, 9), true},
		{"write narrowed", []Range{w(0, 9)}, w(2, 5), true},
		{"read narrowed", []Range{r(0, 9)}, r(2, 5), true},
		{"read upgraded to write", []Range{r(0, 9)}, w(0, 9), false},
		{"wider than held", []Range{w(0, 9)}, r(0, 10), false},
		{"adjacent pieces", []Range{w(5, 9), w(0, 4)}, r(0, 9), true},
		{"gap between pieces", []Range{w(0, 3), w(5, 9)}, r(0, 9), false},
		{"mixed types for a read", []Range{r(0, 4), w(5, 9)}, r(0, 9), true},
		{"to EOF", []Range{w(0, math.MaxUint64)}, r(100, math.MaxUint64), true},
		{"other owner", []Range{{Start: 0, End: 9, Type: Write, Sid: 1, Owner: 2}}, r(0, 9), false},
		{"other session", []Range{{Start: 0, End: 9, Type: Write, Sid: 2, Owner: 1}}, r(0, 9), false},
		{"other namespace", []Range{{Start: 0, End: 9, Type: Write, Sid: 1, Owner: 1, IsFlock: true}}, r(0, 9), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := Covers(tc.held, tc.lk); got != tc.want {
				t.Fatalf("Covers(%v, %v) = %v, want %v", tc.held, tc.lk, got, tc.want)
			}
		})
	}
}

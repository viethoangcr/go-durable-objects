package linearizability

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
	"time"

	"github.com/anishathalye/porcupine"
)

type kind int

const (
	read kind = iota
	increment
	mismatchedReplay
)

type input struct {
	kind       kind
	actor, key string
	// Reads returning the same value commute, and all of them must happen
	// before the next increment. A read has its position by call time among
	// them and an increment has their number for each value, so the search takes
	// the only useful order instead of trying every subset of concurrent reads.
	position int
	reads    map[int64]int
}

type state struct {
	value int64
	reads int // of value, so far
}

// A nil output is an increment whose result no client saw.
type output *int64

var counter = porcupine.Model{
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		index := make(map[string]int)
		var partitions [][]porcupine.Operation
		for _, op := range history {
			actor := op.Input.(input).actor
			i, ok := index[actor]
			if !ok {
				i = len(partitions)
				index[actor] = i
				partitions = append(partitions, nil)
			}
			partitions[i] = append(partitions[i], op)
		}
		return partitions
	},
	Init: func() any { return state{} },
	Step: func(before, in, out any) (bool, any) {
		s, op, got := before.(state), in.(input), out.(output)
		switch op.kind {
		case read:
			return *got == s.value && op.position == s.reads, state{s.value, s.reads + 1}
		case increment:
			next := s.value + 1
			return s.reads == op.reads[s.value] && (got == nil || *got == next), state{value: next}
		default:
			return false, s
		}
	},
	DescribeState: func(s any) string { return fmt.Sprint(s.(state).value) },
	DescribeOperation: func(in, out any) string {
		op, result := in.(input), "?"
		if got := out.(output); got != nil {
			result = fmt.Sprint(*got)
		}
		switch op.kind {
		case read:
			return fmt.Sprintf("%s: get() -> %s", op.actor, result)
		case increment:
			return fmt.Sprintf("%s: increment(%s) -> %s", op.actor, op.key, result)
		default:
			return fmt.Sprintf("%s: replay(%s) -> %s, not the original result", op.actor, op.key, result)
		}
	},
}

// mutation merges the attempts sharing one key. It takes effect once, after the
// first attempt that was not rejected and before the first acknowledgment.
type mutation struct {
	client    int
	call, ret int64
	value     output
}

// operations converts attempts to the operations the model checks. A mutation
// that was never acknowledged returns after everything else, where it cannot
// influence any result, so it may also never have happened. Reads without a
// result and rejected attempts constrain nothing and become annotations.
func operations(history []Attempt) ([]porcupine.Operation, []porcupine.Annotation) {
	history = slices.Clone(history)
	slices.SortStableFunc(history, func(a, b Attempt) int { return cmp.Compare(a.Call, b.Call) })
	type id struct{ actor, key string }
	clients := make(map[string]int)
	mutations := make(map[id]*mutation)
	end := int64(math.MinInt64)
	var order []id
	var notes []porcupine.Annotation
	for _, a := range history {
		end = max(end, a.Call+1, a.Return+1)
		client, ok := clients[a.Client]
		if !ok {
			client = len(clients)
			clients[a.Client] = client
		}
		if a.Outcome != OK {
			what := "unknown"
			if a.Outcome == Rejected {
				what = "rejected"
			}
			notes = append(notes, porcupine.Annotation{Tag: a.Client, Start: a.Call, End: a.Return,
				Description: fmt.Sprintf("%s: %q %s", a.Actor, a.Key, what)})
		}
		if a.Key == "" || a.Outcome == Rejected {
			continue
		}
		key := id{a.Actor, a.Key}
		m := mutations[key]
		if m == nil {
			m = &mutation{client: client, call: a.Call, ret: math.MaxInt64}
			mutations[key] = m
			order = append(order, key)
		}
		if a.Outcome == OK && a.Return < m.ret {
			m.ret, m.value = a.Return, &a.Value
		}
	}

	reads := make(map[string]map[int64]int)
	var ops []porcupine.Operation
	for _, a := range history {
		op := porcupine.Operation{ClientId: clients[a.Client], Metadata: a.Client,
			Input: input{kind: read, actor: a.Actor, position: reads[a.Actor][a.Value]}, Output: output(&a.Value), Call: a.Call, Return: a.Return}
		if a.Outcome != OK {
			continue
		}
		if a.Key != "" {
			if a.Value == *mutations[id{a.Actor, a.Key}].value {
				continue
			}
			op.Input = input{kind: mismatchedReplay, actor: a.Actor, key: a.Key}
		} else {
			if reads[a.Actor] == nil {
				reads[a.Actor] = make(map[int64]int)
			}
			reads[a.Actor][a.Value]++
		}
		ops = append(ops, op)
	}
	lanes := len(clients)
	for _, key := range order {
		m := mutations[key]
		if m.value == nil {
			// Its client moves on, so draw it on a lane of its own.
			m.client, m.ret = lanes, end
			lanes++
		}
		ops = append(ops, porcupine.Operation{ClientId: m.client,
			Input: input{kind: increment, actor: key.actor, key: key.key, reads: reads[key.actor]}, Output: m.value, Call: m.call, Return: m.ret})
	}
	return ops, notes
}

// Check returns an error unless every actor's history is linearizable from an
// initial counter of zero. The error names an interactive HTML timeline in
// os.TempDir. Call it outside a synctest bubble: the search limit is real time.
func Check(history []Attempt) error {
	return check(history, time.Minute)
}

func check(history []Attempt, limit time.Duration) error {
	ops, notes := operations(history)
	if len(ops) == 0 {
		return errors.New("empty history")
	}
	result, info := porcupine.CheckOperationsVerbose(counter, ops, limit)
	if result == porcupine.Ok {
		return nil
	}
	verdict := "is not linearizable"
	if result != porcupine.Illegal {
		verdict = fmt.Sprintf("is undecided (%s) after %v", result, limit)
	}
	err := fmt.Errorf("history of %d attempts %s", len(history), verdict)
	info.AddAnnotations(notes)
	file, createErr := os.CreateTemp("", "linearizability-*.html")
	if createErr != nil {
		return errors.Join(err, createErr)
	}
	if writeErr := errors.Join(porcupine.Visualize(counter, info, file), file.Close()); writeErr != nil {
		return errors.Join(err, writeErr)
	}
	return fmt.Errorf("%w; timeline: %s", err, file.Name())
}

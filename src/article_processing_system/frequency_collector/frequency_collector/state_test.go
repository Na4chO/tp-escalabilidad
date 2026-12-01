package frequencycollector

import (
	"reflect"
	"testing"

	"github.com/Na4chO/tp-escalabilidad/common/inner"
)

func words(language string, w ...string) inner.AbstractWords {
	return inner.AbstractWords{InLanguage: language, Words: w}
}

func commit(t *testing.T, state freqState, batch []inner.AbstractWords, results uint32) freqState {
	t.Helper()
	record, err := batchRecord{Items: batch, Results: results}.Encode()
	if err != nil {
		t.Fatal(err)
	}
	state, err = state.Apply(record)
	if err != nil {
		t.Fatal(err)
	}
	return state
}

func TestIntersectionsAcrossBatches(t *testing.T) {
	var state freqState
	first := []inner.AbstractWords{words("en", "house", "dog")}
	state = commit(t, state, first, 0)

	second := []inner.AbstractWords{words("fr", "house", "chat")}
	if got, want := state.intersections(second), [][]string{{"house"}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("intersections = %v, want %v", got, want)
	}
	state = commit(t, state, second, 1)

	third := []inner.AbstractWords{words("en", "chat", "house")}
	if got, want := state.intersections(third), [][]string{{"chat"}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("intersections = %v, want %v", got, want)
	}
}

func TestIntersectionsWithinABatch(t *testing.T) {
	var state freqState
	batch := []inner.AbstractWords{words("fr", "maison"), words("en", "maison")}
	if got, want := state.intersections(batch), [][]string{nil, {"maison"}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("intersections = %v, want %v", got, want)
	}
}

func TestIntersectionsDontChangeTheState(t *testing.T) {
	state := commit(t, freqState{}, []inner.AbstractWords{words("en", "house")}, 0)
	batch := []inner.AbstractWords{words("fr", "house")}

	first := state.intersections(batch)
	second := state.intersections(batch)
	if !reflect.DeepEqual(first, second) {
		t.Fatalf("a retry found %v, the first try %v", second, first)
	}
	if freq := state.Words["house"]; freq.EnglishFrequency != 1 || freq.FrenchFrequency != 0 {
		t.Fatalf("computing the intersections changed the state: %+v", *freq)
	}
}

func TestApplyCountsLikeTheIntersections(t *testing.T) {
	batch := []inner.AbstractWords{words("en", "a", "b", "a"), words("fr", "b"), words("de", "a")}
	state := commit(t, freqState{}, batch, 1)

	want := map[string]idiomsFrequency{"a": {EnglishFrequency: 2}, "b": {EnglishFrequency: 1, FrenchFrequency: 1}}
	if len(state.Words) != len(want) {
		t.Fatalf("words = %v, want %v", state.Words, want)
	}
	for word, freq := range want {
		if *state.Words[word] != freq {
			t.Errorf("%s = %+v, want %+v", word, *state.Words[word], freq)
		}
	}
	if state.Processed != 3 || state.Results != 1 {
		t.Errorf("processed = %d, results = %d, want 3 and 1", state.Processed, state.Results)
	}
}

func TestEncodeDecode(t *testing.T) {
	state := commit(t, freqState{}, []inner.AbstractWords{words("en", "house"), words("fr", "house")}, 1)

	decoded, err := freqState{}.Decode(state.Encode())
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(decoded, state) {
		t.Fatalf("decoded %+v, want %+v", decoded, state)
	}
}

// Command checkhistory checks the JSON lines written by scripts/kind/history.py
// for linearizability.
package main

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log"
	"os"

	"github.com/viethoangcr/go-durable-objects/internal/testutil/linearizability"
)

func main() {
	n, err := check(os.Stdin)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("linearizable history of", n, "attempts")
}

func check(r io.Reader) (int, error) {
	var history []linearizability.Attempt
	dec := jsontext.NewDecoder(r)
	for {
		var line struct {
			linearizability.Attempt
			Status int
		}
		if err := json.UnmarshalDecode(dec, &line, json.MatchCaseInsensitiveNames(true)); errors.Is(err, io.EOF) {
			return len(history), linearizability.Check(history)
		} else if err != nil {
			return 0, err
		}
		line.Outcome = linearizability.HTTPOutcome(line.Status)
		history = append(history, line.Attempt)
	}
}

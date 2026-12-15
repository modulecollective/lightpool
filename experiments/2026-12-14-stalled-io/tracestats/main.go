// Command tracestats reads one saved attempt directory and prints, tab
// separated, the trace facts the summary does not carry, split by observer
// class (impaired = in spec.json's anomaly set). Only events in the measured
// interval [warm-up, horizon] count, and only changes made by running nodes.
//
//	impairedProbeTimeouts healthyProbeTimeouts impairedMaxHealth healthyMaxHealth
//	impairedHealthySuspicionStarts healthyHealthySuspicionStarts chunkOrder
//
// A suspicion start is a "suspicion" change whose outcome begins "started:".
// chunkOrder is "ordered" when no stream write ever has two chunks in flight:
// each chunk of a write arrives before the next is sent. With the simulator
// refusing a second write on a direction until the first is delivered, that
// keeps every stream direction in send order whatever the delay. Otherwise
// it names the first write that broke it. Standard library only, like every
// record tool.
package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

type change struct {
	Kind    string `json:"kind"`
	Node    string `json:"node"`
	Subject string `json:"subject"`
	Phase   string `json:"phase"`
	Outcome string `json:"outcome"`
	Summary *struct {
		Health string `json:"health"`
	} `json:"summary"`
}

type traffic struct {
	ID        string `json:"id"`
	Transport string `json:"transport"`
	Stage     string `json:"stage"`
	From      string `json:"from"`
	To        string `json:"to"`
	Detail    string `json:"detail"`
}

type event struct {
	Type    string    `json:"type"`
	Time    string    `json:"time"`
	Changes []change  `json:"changes"`
	Traffic []traffic `json:"traffic"`
}

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: tracestats ATTEMPT_DIRECTORY")
		os.Exit(2)
	}
	if err := run(os.Args[1]); err != nil {
		fmt.Fprintln(os.Stderr, "tracestats:", err)
		os.Exit(1)
	}
}

func run(dir string) error {
	var spec struct {
		Anomaly   []string `json:"anomaly"`
		WarmupNS  int64    `json:"warmupNS,string"`
		HorizonNS int64    `json:"horizonNS,string"`
	}
	raw, err := os.ReadFile(filepath.Join(dir, "spec.json"))
	if err != nil {
		return err
	}
	if err = json.Unmarshal(raw, &spec); err != nil {
		return err
	}
	file, err := os.Open(filepath.Join(dir, "trace.ndjson"))
	if err != nil {
		return err
	}
	defer func() { _ = file.Close() }()
	impaired := func(n string) int {
		if slices.Contains(spec.Anomaly, n) {
			return 0
		}
		return 1
	}
	var timeouts, maxHealth, starts [2]int64
	// A stream chunk's traffic record carries its write's id.
	inflight := map[string]int{}
	disorder := ""
	reader := bufio.NewReaderSize(file, 1<<20)
	for {
		line, err := reader.ReadBytes('\n')
		if len(line) > 0 {
			var e event
			if jerr := json.Unmarshal(line, &e); jerr != nil {
				return jerr
			}
			if e.Type == "event" {
				at, perr := strconv.ParseInt(e.Time, 10, 64)
				if perr != nil {
					return perr
				}
				measured := at >= spec.WarmupNS && at <= spec.HorizonNS
				for _, c := range e.Changes {
					if !measured {
						break
					}
					class := impaired(c.Node)
					switch {
					case c.Kind == "probe" && c.Phase == "finished" && c.Outcome == "timeout":
						timeouts[class]++
					case c.Kind == "summary" && c.Summary != nil:
						h, herr := strconv.ParseInt(c.Summary.Health, 10, 64)
						if herr != nil {
							return herr
						}
						maxHealth[class] = max(maxHealth[class], h)
					case c.Kind == "suspicion" && strings.HasPrefix(c.Outcome, "started:") && impaired(c.Subject) == 1:
						starts[class]++
					}
				}
				for _, t := range e.Traffic {
					if t.Transport != "stream" || t.Detail != "" {
						continue
					}
					key := t.ID + " " + t.From + ">" + t.To
					switch t.Stage {
					case "sent":
						if inflight[key] > 0 && disorder == "" {
							disorder = key
						}
						inflight[key]++
					case "arrival":
						inflight[key]--
						if inflight[key] == 0 {
							delete(inflight, key)
						}
					}
				}
			}
		}
		if err != nil {
			break
		}
	}
	order := "ordered"
	if disorder != "" {
		order = strings.ReplaceAll(disorder, " ", ":")
	}
	fmt.Printf("%d\t%d\t%d\t%d\t%d\t%d\t%s\n", timeouts[0], timeouts[1], maxHealth[0], maxHealth[1], starts[0], starts[1], order)
	return nil
}

package agent

import (
	"bufio"
	"bytes"
	"net/http"
	"os/exec"
	"regexp"
	"strings"
)

// UnitResult is the outcome of one unit test that ran in this pod.
type UnitResult struct {
	Status string   `json:"status"`
	Output []string `json:"output"`
}

var (
	unitRun  = regexp.MustCompile(`=== RUN\s+([^\s/]+)`)
	unitDone = regexp.MustCompile(`--- (PASS|FAIL|SKIP): ([^\s/]+) `)
)

// tail keeps the last lines of the output of a test.
func tail(lines []string, line string) []string {
	lines = append(lines, line)
	if len(lines) > 20 {
		lines = lines[1:]
	}
	return lines
}

// runUnit runs unit tests from a test binary of the image, and replies with the
// result of each. Under "" is the end of the whole output.
func runUnit(w http.ResponseWriter, r *http.Request) {
	spec := struct {
		Binary string   `json:"binary"`
		Tests  []string `json:"tests"`
	}{}
	if !body(w, r, &spec) {
		return
	}
	if spec.Binary != "tests" && spec.Binary != "manager" {
		http.Error(w, "unknown test binary", http.StatusBadRequest)
		return
	}
	cmd := exec.Command("/usr/local/bin/"+spec.Binary+".test", "-test.v", "-test.timeout=5m",
		"-test.run=^("+strings.Join(spec.Tests, "|")+")$")
	cmd.Dir = "/tmp"
	output, err := cmd.CombinedOutput()

	results := map[string]*UnitResult{"": {}}
	current := ""
	scanner := bufio.NewScanner(bytes.NewReader(output))
	scanner.Buffer(make([]byte, 64*1024), 16*1024*1024)
	for scanner.Scan() {
		line := scanner.Text()
		if len(line) > 300 {
			line = line[:300]
		}
		results[""].Output = tail(results[""].Output, line)
		if m := unitRun.FindStringSubmatch(line); m != nil {
			current = m[1]
			results[current] = &UnitResult{}
		} else if m := unitDone.FindStringSubmatch(line); m != nil {
			if result, ok := results[m[2]]; ok {
				result.Status = m[1]
			}
			current = ""
		} else if current != "" {
			results[current].Output = tail(results[current].Output, line)
		}
	}
	if err != nil {
		results[""].Status = err.Error()
	}
	reply(w, results)
}

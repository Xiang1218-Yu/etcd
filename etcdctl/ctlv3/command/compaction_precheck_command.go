// Copyright 2026 The etcd Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package command

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"

	"github.com/olekukonko/tablewriter"
	"github.com/olekukonko/tablewriter/tw"
	"github.com/spf13/cobra"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/pkg/v3/cobrautl"
)

var compactionPrecheckRev int64

// epCompactionPrecheck is the per-endpoint result of a compaction precheck.
type epCompactionPrecheck struct {
	Ep   string                               `json:"endpoint"`
	Resp *clientv3.CompactionPrecheckResponse `json:"report,omitempty"`
	Err  string                               `json:"error,omitempty"`
}

// NewCompactionPrecheckCommand returns the cobra command for "compaction-precheck".
func NewCompactionPrecheckCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "compaction-precheck [options]",
		Short: "Read-only report of watches/read transactions/linearizable reads depending on historical revisions before compaction",
		Long: `Read-only precheck estimating the impact of compaction.

It reports the active watches, in-flight read transactions and pending
linearizable reads that still depend on event history, assesses a risk
level for each dependency, and suggests the largest revision that is safe
to compact to on each endpoint.

The command never compacts, defragments or modifies any watch.`,
		Run:     compactionPrecheckCommandFunc,
		GroupID: groupClusterMaintenanceID,
	}
	cmd.Flags().Int64Var(&compactionPrecheckRev, "revision", 0, "Planned compaction revision to evaluate (default: current revision)")
	cmd.PersistentFlags().BoolVar(&epClusterEndpoints, "cluster", false, "use all endpoints from the cluster member list")
	return cmd
}

func compactionPrecheckCommandFunc(cmd *cobra.Command, args []string) {
	if len(args) != 0 {
		cobrautl.ExitWithError(cobrautl.ExitBadArgs, fmt.Errorf("compaction-precheck command does not accept arguments"))
	}

	cfg := clientConfigFromCmd(cmd)
	outputType, err := cmd.Flags().GetString("write-out")
	if err != nil {
		cobrautl.ExitWithError(cobrautl.ExitError, err)
	}
	isHex, _ := cmd.Flags().GetBool("hex")

	var reports []epCompactionPrecheck
	var failed bool
	for _, ep := range endpointsFromCluster(cmd) {
		cfg.Endpoints = []string{ep}
		c := mustClient(cfg)
		ctx, cancel := commandCtx(cmd)
		resp, serr := c.CompactionPrecheck(ctx, ep, compactionPrecheckRev)
		cancel()
		c.Close()
		if serr != nil {
			failed = true
			fmt.Fprintf(os.Stderr, "Failed to check compaction impact on endpoint %s (%v)\n", ep, serr)
			reports = append(reports, epCompactionPrecheck{Ep: ep, Err: serr.Error()})
			continue
		}
		reports = append(reports, epCompactionPrecheck{Ep: ep, Resp: resp})
	}

	printCompactionPrecheckReports(reports, outputType, isHex)

	if failed {
		os.Exit(cobrautl.ExitError)
	}
}

func printCompactionPrecheckReports(reports []epCompactionPrecheck, outputType string, isHex bool) {
	switch outputType {
	case "json":
		printCompactionPrecheckJSON(reports)
	case "table":
		printCompactionPrecheckTable(reports, isHex)
	case "simple", "":
		printCompactionPrecheckSimple(reports, isHex)
	default:
		cobrautl.ExitWithError(cobrautl.ExitBadFeature, fmt.Errorf("%s not supported as output format for compaction-precheck", outputType))
	}
}

func printCompactionPrecheckJSON(reports []epCompactionPrecheck) {
	type depDTO struct {
		Source   string `json:"source"`
		Risk     string `json:"risk"`
		Revision int64  `json:"revision"`
		WatchID  int64  `json:"watch_id,omitempty"`
		Key      string `json:"key,omitempty"`
		RangeEnd string `json:"range_end,omitempty"`
		Blocked  bool   `json:"blocked"`
		Detail   string `json:"detail,omitempty"`
	}
	type reportDTO struct {
		Endpoint          string   `json:"endpoint"`
		CurrentRevision   int64    `json:"current_revision"`
		CompactedRevision int64    `json:"compacted_revision"`
		PlannedRevision   int64    `json:"planned_revision"`
		SafeRevision      int64    `json:"safe_revision"`
		MaxRisk           string   `json:"max_risk"`
		Dependencies      []depDTO `json:"dependencies"`
		Error             string   `json:"error,omitempty"`
	}
	out := make([]reportDTO, 0, len(reports))
	for _, r := range reports {
		dto := reportDTO{Endpoint: r.Ep, Error: r.Err}
		if r.Resp != nil {
			dto.CurrentRevision = r.Resp.GetCurrentRevision()
			dto.CompactedRevision = r.Resp.GetCompactedRevision()
			dto.PlannedRevision = r.Resp.GetPlannedRevision()
			dto.SafeRevision = r.Resp.GetSafeRevision()
			dto.MaxRisk = r.Resp.GetMaxRisk().String()
			for _, d := range r.Resp.GetDependencies() {
				dto.Dependencies = append(dto.Dependencies, depDTO{
					Source:   d.GetSource().String(),
					Risk:     d.GetRisk().String(),
					Revision: d.GetRevision(),
					WatchID:  d.GetWatchId(),
					Key:      precheckBytesToString(d.GetKey()),
					RangeEnd: precheckBytesToString(d.GetRangeEnd()),
					Blocked:  d.GetBlocked(),
					Detail:   d.GetDetail(),
				})
			}
		}
		out = append(out, dto)
	}
	b, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		cobrautl.ExitWithError(cobrautl.ExitError, err)
	}
	fmt.Println(string(b))
}

func printCompactionPrecheckTable(reports []epCompactionPrecheck, isHex bool) {
	summaryCfg := tablewriter.NewConfigBuilder().WithRowAlignment(tw.AlignRight)
	summary := tablewriter.NewTable(os.Stdout, tablewriter.WithConfig(summaryCfg.Build()))
	summary.Header([]string{"endpoint", "current revision", "compacted revision", "planned revision", "safe revision", "max risk", "dependencies", "blocked", "error"})
	for _, r := range reports {
		if r.Resp == nil {
			summary.Append([]string{r.Ep, "", "", "", "", "", "", "", r.Err})
			continue
		}
		blocked := 0
		for _, d := range r.Resp.GetDependencies() {
			if d.GetBlocked() {
				blocked++
			}
		}
		summary.Append([]string{
			r.Ep,
			fmt.Sprint(r.Resp.GetCurrentRevision()),
			fmt.Sprint(r.Resp.GetCompactedRevision()),
			fmt.Sprint(r.Resp.GetPlannedRevision()),
			fmt.Sprint(r.Resp.GetSafeRevision()),
			precheckRiskShort(r.Resp.GetMaxRisk()),
			fmt.Sprint(len(r.Resp.GetDependencies())),
			fmt.Sprint(blocked),
			r.Err,
		})
	}
	summary.Render()

	depCfg := tablewriter.NewConfigBuilder().WithRowAlignment(tw.AlignRight)
	deps := tablewriter.NewTable(os.Stdout, tablewriter.WithConfig(depCfg.Build()))
	deps.Header([]string{"endpoint", "source", "risk", "revision", "watch id", "key", "range end", "blocked", "detail"})
	for _, r := range reports {
		if r.Resp == nil {
			continue
		}
		for _, d := range r.Resp.GetDependencies() {
			deps.Append([]string{
				r.Ep,
				precheckSourceShort(d.GetSource()),
				precheckRiskShort(d.GetRisk()),
				fmt.Sprint(d.GetRevision()),
				fmt.Sprint(d.GetWatchId()),
				precheckKeyString(d.GetKey(), isHex),
				precheckKeyString(d.GetRangeEnd(), isHex),
				fmt.Sprint(d.GetBlocked()),
				d.GetDetail(),
			})
		}
	}
	deps.Render()
}

func printCompactionPrecheckSimple(reports []epCompactionPrecheck, isHex bool) {
	for _, r := range reports {
		if r.Resp == nil {
			fmt.Fprintf(os.Stderr, "%s: precheck failed: %s\n", r.Ep, r.Err)
			continue
		}
		resp := r.Resp
		blocked := 0
		for _, d := range resp.GetDependencies() {
			if d.GetBlocked() {
				blocked++
			}
		}
		fmt.Printf("endpoint: %s\n", r.Ep)
		fmt.Printf("current revision: %d, compacted revision: %d, planned revision: %d\n",
			resp.GetCurrentRevision(), resp.GetCompactedRevision(), resp.GetPlannedRevision())
		fmt.Printf("suggested safe revision: %d, max risk: %s, dependencies: %d (blocked: %d)\n",
			resp.GetSafeRevision(), precheckRiskShort(resp.GetMaxRisk()), len(resp.GetDependencies()), blocked)
		if len(resp.GetDependencies()) == 0 {
			fmt.Println("no active consumer depends on the history; compaction is safe up to the current revision")
		}
		for _, d := range resp.GetDependencies() {
			line := fmt.Sprintf("  %-17s %-7s revision=%d blocked=%t",
				precheckSourceShort(d.GetSource()), precheckRiskShort(d.GetRisk()), d.GetRevision(), d.GetBlocked())
			if d.GetSource() == clientv3.CompactionDependencyWatch {
				line += fmt.Sprintf(" watch-id=%d key=%q range-end=%q",
					d.GetWatchId(), precheckKeyString(d.GetKey(), isHex), precheckKeyString(d.GetRangeEnd(), isHex))
			}
			line += fmt.Sprintf(" detail=%s", d.GetDetail())
			fmt.Println(line)
		}
		fmt.Println()
	}
}

func precheckSourceShort(s clientv3.CompactionDependencySource) string {
	switch s {
	case clientv3.CompactionDependencyWatch:
		return "watch"
	case clientv3.CompactionDependencyTxnRead:
		return "txn-read"
	case clientv3.CompactionDependencyLinearizableRead:
		return "linearizable-read"
	default:
		return "unknown"
	}
}

func precheckRiskShort(r clientv3.CompactionRiskLevel) string {
	switch r {
	case clientv3.CompactionRiskNone:
		return "NONE"
	case clientv3.CompactionRiskLow:
		return "LOW"
	case clientv3.CompactionRiskMedium:
		return "MEDIUM"
	case clientv3.CompactionRiskHigh:
		return "HIGH"
	default:
		return "UNKNOWN"
	}
}

func precheckKeyString(b []byte, isHex bool) string {
	if isHex && len(b) > 0 {
		return addHexPrefix(hex.EncodeToString(b))
	}
	return string(b)
}

func precheckBytesToString(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	return string(b)
}

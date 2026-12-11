/*
Copyright 2026 The CNMSQL - CloudNative for MySQL Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package version

import (
	"strings"
	"testing"
)

func TestParse(t *testing.T) {
	cases := []struct {
		in                  string
		major, minor, patch int
		wantErr             bool
	}{
		{"8.0.36", 8, 0, 36, false},
		{"5.7.44-48", 5, 7, 44, false},
		{"8.4", 8, 4, 0, false},
		{"v9.0.1", 9, 0, 1, false},
		{"8.0.23", 8, 0, 23, false},
		{"26.7.0", 26, 7, 0, false},   // calendar version YY.M.P
		{"26.10.1", 26, 10, 1, false}, // two-digit month is a whole minor, not 26.1
		{"26.7-1", 26, 7, 0, false},   // image tag: build suffix dropped, series kept
		{"", 0, 0, 0, true},
		{"abc", 0, 0, 0, true},
		{"8.x.1", 0, 0, 0, true},
	}
	for _, tc := range cases {
		v, err := Parse(tc.in)
		if tc.wantErr {
			if err == nil {
				t.Errorf("Parse(%q): expected error", tc.in)
			}
			continue
		}
		if err != nil {
			t.Errorf("Parse(%q): unexpected error %v", tc.in, err)
			continue
		}
		if v.Major != tc.major || v.Minor != tc.minor || v.Patch != tc.patch {
			t.Errorf("Parse(%q) = %d.%d.%d, want %d.%d.%d",
				tc.in, v.Major, v.Minor, v.Patch, tc.major, tc.minor, tc.patch)
		}
	}
}

func TestAtLeast(t *testing.T) {
	v := Version{Major: 8, Minor: 0, Patch: 23}
	cases := []struct {
		major, minor, patch int
		want                bool
	}{
		{5, 7, 8, true},
		{8, 0, 22, true},
		{8, 0, 23, true},
		{8, 0, 24, false},
		{8, 4, 0, false},
		{9, 0, 0, false},
	}
	for _, tc := range cases {
		if got := v.AtLeast(tc.major, tc.minor, tc.patch); got != tc.want {
			t.Errorf("8.0.23.AtLeast(%d.%d.%d) = %v, want %v",
				tc.major, tc.minor, tc.patch, got, tc.want)
		}
	}
}

func TestFeatureGates(t *testing.T) {
	cases := []struct {
		ver          string
		replicaTerms bool
		superRO      bool
		logReplica   bool
	}{
		{"5.7.7", false, false, false},
		{"5.7.8", false, true, false},
		{"5.7.44", false, true, false},
		{"8.0.22", false, true, true},
		{"8.0.23", true, true, true},
		{"8.4.0", true, true, true},
		{"9.0.1", true, true, true},
	}
	for _, tc := range cases {
		v, err := Parse(tc.ver)
		if err != nil {
			t.Fatalf("Parse(%q): %v", tc.ver, err)
		}
		if got := v.UsesReplicaTerminology(); got != tc.replicaTerms {
			t.Errorf("%s UsesReplicaTerminology = %v, want %v", tc.ver, got, tc.replicaTerms)
		}
		if got := v.HasSuperReadOnly(); got != tc.superRO {
			t.Errorf("%s HasSuperReadOnly = %v, want %v", tc.ver, got, tc.superRO)
		}
		if got := v.HasLogReplicaUpdates(); got != tc.logReplica {
			t.Errorf("%s HasLogReplicaUpdates = %v, want %v", tc.ver, got, tc.logReplica)
		}
	}
}

func TestCheckUpgrade(t *testing.T) {
	mustParse := func(s string) Version {
		v, err := Parse(s)
		if err != nil {
			t.Fatalf("Parse(%q): %v", s, err)
		}
		return v
	}
	cases := []struct {
		from, to string
		wantErr  bool
	}{
		{"8.0.36", "8.0.40", false}, // patch bump within a series
		{"8.0.36", "8.4.3", false},  // single hop forward
		{"8.4.3", "9.7.1", false},   // single hop to the 9.7 LTS
		{"8.4.3", "9.6.0", true},    // 9.x innovation is no longer a supported target
		{"9.6.0", "9.7.1", true},    // hard cut: legacy 9.x innovation cannot upgrade in place
		{"9.0.1", "9.7.1", true},    // hard cut: legacy 9.x innovation cannot upgrade in place
		{"8.0.36", "9.7.1", true},   // skips 8.4
		{"8.0.36", "9.0.1", true},   // 9.x innovation is not a supported target
		{"9.7.1", "9.6.0", true},    // downgrade / unsupported target
		{"9.0.1", "8.4.3", true},    // unsupported source (legacy innovation)
		{"8.4.3", "8.0.36", true},   // downgrade
		{"5.7.44", "8.0.36", true},  // source series outside chain
		{"8.4.3", "10.0.0", true},   // target series outside chain
		// Calendar versioning: 26.7 is an Innovation release, so it is not in the
		// chain (D20) and no 9.7 -> 26.7 hop is offered.
		{"9.7.1", "26.7.0", true},
		{"26.7.0", "26.7.1", false}, // patch bump within a calendar series is a no-op
	}
	for _, tc := range cases {
		err := CheckUpgrade(mustParse(tc.from), mustParse(tc.to))
		if tc.wantErr && err == nil {
			t.Errorf("CheckUpgrade(%s -> %s): expected error", tc.from, tc.to)
		}
		if !tc.wantErr && err != nil {
			t.Errorf("CheckUpgrade(%s -> %s): unexpected error: %v", tc.from, tc.to, err)
		}
	}
}

// TestReleasesCheckUpgrade encodes MySQL's upgrade paths table
// (https://dev.mysql.com/doc/refman/8.4/en/upgrade-paths.html) against a
// registry that includes the Innovation series, so the rule is checked on the
// shape upstream documents even while MySQLReleases lists only LTS series.
func TestReleasesCheckUpgrade(t *testing.T) {
	v := func(major, minor int) Version { return Version{Major: major, Minor: minor} }
	r := Releases{
		{Series: v(5, 7), LTS: true},
		{Series: v(8, 0), LTS: true},
		{Series: v(8, 1)},
		{Series: v(8, 2)},
		{Series: v(8, 3)},
		{Series: v(8, 4), LTS: true},
		{Series: v(9, 0)},
		{Series: v(9, 2)},
		{Series: v(9, 7), LTS: true},
		{Series: v(26, 7)},
	}
	cases := []struct {
		from, to string
		wantErr  string // substring; empty when the upgrade is allowed
	}{
		{"8.4.0", "8.4.4", ""},                         // within an LTS series
		{"8.0.37", "8.4.2", ""},                        // LTS to the next LTS
		{"8.4.0", "9.2.0", ""},                         // LTS to an Innovation before the next LTS
		{"8.1.0", "8.3.0", ""},                         // Innovation to Innovation, same stretch
		{"8.3.0", "8.4.0", ""},                         // Innovation to the next LTS
		{"8.0.40", "8.3.0", ""},                        // LTS to the last Innovation of its stretch
		{"9.7.1", "26.7.0", ""},                        // LTS to the first calendar Innovation
		{"8.3.0", "9.0.0", "upgrade to 8.4 first"},     // Innovation past the next LTS
		{"5.7.44", "8.4.0", "upgrade to 8.0 first"},    // skips an LTS
		{"8.1.0", "9.7.0", "upgrade to 8.4 first"},     // names the first LTS skipped
		{"8.4.0", "26.7.0", "upgrade to 9.7 first"},    // skips 9.7 into calendar versions
		{"9.2.0", "9.0.0", "downgrade"},                // downgrade within a stretch
		{"8.4.0", "8.3.0", "downgrade"},                // downgrade to an Innovation
		{"9.2.0", "9.3.0", "unsupported target MySQL"}, // not in the registry
		{"9.3.0", "9.7.0", "unsupported source MySQL"}, // not in the registry
	}
	for _, tc := range cases {
		from, err := Parse(tc.from)
		if err != nil {
			t.Fatal(err)
		}
		to, err := Parse(tc.to)
		if err != nil {
			t.Fatal(err)
		}
		err = r.CheckUpgrade(from, to, "MySQL")
		switch {
		case tc.wantErr == "" && err != nil:
			t.Errorf("CheckUpgrade(%s -> %s): unexpected error: %v", tc.from, tc.to, err)
		case tc.wantErr != "" && err == nil:
			t.Errorf("CheckUpgrade(%s -> %s): expected error containing %q", tc.from, tc.to, tc.wantErr)
		case tc.wantErr != "" && !strings.Contains(err.Error(), tc.wantErr):
			t.Errorf("CheckUpgrade(%s -> %s) = %v, want error containing %q", tc.from, tc.to, err, tc.wantErr)
		}
	}
}

// TestMySQLReleasesOrdered guards the registry invariant CheckUpgrade relies on:
// series strictly ascending, each listed once.
func TestMySQLReleasesOrdered(t *testing.T) {
	if err := MySQLReleases.Validate(); err != nil {
		t.Error(err)
	}
	unordered := Releases{{Series: Version{Major: 8, Minor: 4}}, {Series: Version{Major: 8, Minor: 0}}}
	if unordered.Validate() == nil {
		t.Error("Validate accepted a registry out of order")
	}
	if (Releases{}).Validate() == nil {
		t.Error("Validate accepted an empty registry")
	}
}

func TestCalendarSeriesOrdering(t *testing.T) {
	// YY.M compares month numerically: 26.10 is after 26.4, and every calendar
	// release is past every 8.x / 9.x feature gate.
	oct := Version{Major: 26, Minor: 10}
	if !oct.AtLeast(26, 4, 0) {
		t.Error("26.10 should be at least 26.4")
	}
	if !oct.AtLeast(9, 7, 0) || !oct.HasAdminInterface() || !oct.UsesResetBinaryLogsAndGtids() {
		t.Error("26.10 should pass the 8.x / 9.x feature gates")
	}
	if got := (Version{Major: 26, Minor: 10, Patch: 3}).Series(); got != oct {
		t.Errorf("Series() = %v, want 26.10", got)
	}
}

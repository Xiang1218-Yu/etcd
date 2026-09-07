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

package auth

import (
	"sort"
	"strconv"

	"go.uber.org/zap"

	"go.etcd.io/etcd/api/v3/authpb"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/pkg/v3/adt"
)

// CheckPermissions simulates a batch of permission checks for the given user
// against read/write key requests. It is a dry-run inspection API:
//   - it never executes any KV, lease or watch operation;
//   - it never modifies the auth store or any other state;
//   - it only reads the in-memory/auth-backend permission data.
//
// The returned decisions follow the same semantics as real request
// authorization (see isOpPermitted): root role grants everything, point
// requests are allowed when any granted permission intersects the key, range
// requests are allowed only when granted permissions cover the whole range,
// and the tenant prefix is applied exactly like the namespace prefixing used
// for tenant isolation.
func (as *authStore) CheckPermissions(r *pb.AuthCheckPermissionsRequest) (*pb.AuthCheckPermissionsResponse, error) {
	if r == nil || len(r.Name) == 0 {
		return nil, ErrUserEmpty
	}
	if len(r.Checks) == 0 {
		return nil, ErrPermissionNotGiven
	}
	for _, c := range r.Checks {
		if c == nil || len(c.Key) == 0 {
			return nil, ErrEmptyKey
		}
		switch c.PermType {
		case authpb.Permission_READ, authpb.Permission_WRITE, authpb.Permission_READWRITE:
		default:
			return nil, ErrPermissionNotGiven
		}
	}

	resp := &pb.AuthCheckPermissionsResponse{
		Results: make([]*pb.PermissionCheckResult, len(r.Checks)),
	}

	// Authentication is disabled, so no permission is enforced. Real requests
	// take the same short-circuit in isOpPermitted()/IsAdminPermitted().
	if !as.IsAuthEnabled() {
		for i, c := range r.Checks {
			key, rangeEnd := prefixCheckInterval(r.TenantPrefix, c.Key, c.RangeEnd)
			resp.Results[i] = &pb.PermissionCheckResult{
				Allowed:  true,
				PermType: c.PermType,
				Key:      key,
				RangeEnd: rangeEnd,
				Coverage: pb.PermissionCheckResult_FULL,
			}
		}
		return resp, nil
	}

	tx := as.be.ReadTx()
	tx.RLock()
	defer tx.RUnlock()

	user := tx.UnsafeGetUser(r.Name)
	if user == nil {
		as.lg.Error(
			"cannot find a user for permission simulation",
			zap.String("user-name", r.Name),
		)
		return nil, ErrUserNotFound
	}

	readPerms, writePerms := buildGrantedRuleTrees(tx, user)

	for i, c := range r.Checks {
		key, rangeEnd := prefixCheckInterval(r.TenantPrefix, c.Key, c.RangeEnd)
		res := &pb.PermissionCheckResult{
			PermType: c.PermType,
			Key:      key,
			RangeEnd: rangeEnd,
		}

		// The root role grants permission on all ranges, identical to the
		// short-circuit in isOpPermitted(). Report the synthetic root rule as
		// the matched rule for traceability.
		if hasRootRole(user) {
			res.Allowed = true
			res.Coverage = pb.PermissionCheckResult_FULL
			res.Matched = []*pb.MatchedPermission{
				{
					Role: rootRole,
					Perm: &authpb.Permission{
						PermType: authpb.Permission_READWRITE,
						Key:      cloneBytes(rootPerm.Key),
						RangeEnd: cloneBytes(rootPerm.RangeEnd),
					},
				},
			}
			resp.Results[i] = res
			continue
		}

		switch c.PermType {
		case authpb.Permission_READ:
			res.Coverage, res.Matched = evaluateGrants(readPerms, key, rangeEnd)
		case authpb.Permission_WRITE:
			res.Coverage, res.Matched = evaluateGrants(writePerms, key, rangeEnd)
		case authpb.Permission_READWRITE:
			readCov, readMatched := evaluateGrants(readPerms, key, rangeEnd)
			writeCov, writeMatched := evaluateGrants(writePerms, key, rangeEnd)
			res.Coverage = minCoverage(readCov, writeCov)
			res.Matched = mergeMatchedRules(readMatched, writeMatched)
		}

		res.Allowed = res.Coverage == pb.PermissionCheckResult_FULL
		if !res.Allowed {
			res.Reason = denialReason(res.Coverage)
		}
		resp.Results[i] = res
	}

	return resp, nil
}

// buildGrantedRuleTrees builds interval trees of the permissions granted to
// the given user, keeping the granting rule (role + permission) as the tree
// value so matched rules can be reported. The interval semantics are identical
// to getMergedPerms() in range_perm_cache.go; only the attached value differs.
func buildGrantedRuleTrees(tx UnsafeAuthReader, user *authpb.User) (readPerms, writePerms adt.IntervalTree) {
	readPerms = adt.NewIntervalTree()
	writePerms = adt.NewIntervalTree()

	insert := func(tree adt.IntervalTree, ivl adt.Interval, rule *pb.MatchedPermission) {
		tree.Insert(ivl, rule)
	}

	for _, roleName := range user.Roles {
		role := tx.UnsafeGetRole(roleName)
		if role == nil {
			continue
		}
		for _, perm := range role.KeyPermission {
			var rangeEnd []byte
			// []byte{0} is the open-ended range marker; it is converted to
			// nil (largest element) for the interval tree, see getMergedPerms().
			if len(perm.RangeEnd) != 1 || perm.RangeEnd[0] != 0 {
				rangeEnd = perm.RangeEnd
			}

			var ivl adt.Interval
			if len(perm.RangeEnd) != 0 {
				ivl = adt.NewBytesAffineInterval(perm.Key, rangeEnd)
			} else {
				ivl = adt.NewBytesAffinePoint(perm.Key)
			}

			rule := &pb.MatchedPermission{
				Role: roleName,
				Perm: &authpb.Permission{
					PermType: perm.PermType,
					Key:      cloneBytes(perm.Key),
					RangeEnd: cloneBytes(perm.RangeEnd),
				},
			}

			switch perm.PermType {
			case authpb.Permission_READWRITE:
				insert(readPerms, ivl, rule)
				insert(writePerms, ivl, rule)
			case authpb.Permission_READ:
				insert(readPerms, ivl, rule)
			case authpb.Permission_WRITE:
				insert(writePerms, ivl, rule)
			}
		}
	}

	return readPerms, writePerms
}

// evaluateGrants reports how much of the requested key/range is covered by the
// granted permissions in tree, together with the intersecting granted rules.
// It mirrors checkKeyPoint()/checkKeyInterval() semantics:
//   - a key point is covered when any granted interval intersects it;
//   - a key range is covered only when granted intervals cover the whole range.
func evaluateGrants(tree adt.IntervalTree, key, rangeEnd []byte) (pb.PermissionCheckResult_Coverage, []*pb.MatchedPermission) {
	var ivl adt.Interval
	if len(rangeEnd) == 0 {
		ivl = adt.NewBytesAffinePoint(key)
	} else {
		end := rangeEnd
		if isOpenEnded(rangeEnd) {
			// nil rangeEnd becomes []byte{}, the largest element, see
			// checkKeyInterval().
			end = nil
		}
		ivl = adt.NewBytesAffineInterval(key, end)
	}

	var matched []*pb.MatchedPermission
	for _, n := range tree.Stab(ivl) {
		if rule, ok := n.Val.(*pb.MatchedPermission); ok {
			matched = append(matched, rule)
		}
	}

	if len(matched) == 0 {
		return pb.PermissionCheckResult_NONE, nil
	}

	if len(rangeEnd) == 0 {
		// Point request: a single intersecting grant covers the point.
		return pb.PermissionCheckResult_FULL, matched
	}

	if tree.Contains(ivl) {
		return pb.PermissionCheckResult_FULL, matched
	}

	// Some granted permissions intersect the range, but they do not cover
	// the whole range. Real range requests are denied in this case.
	return pb.PermissionCheckResult_PARTIAL, matched
}

// minCoverage returns the weaker of two coverages (NONE < PARTIAL < FULL), so
// a READWRITE check is fully covered only when both the read and write
// permissions fully cover the request.
func minCoverage(a, b pb.PermissionCheckResult_Coverage) pb.PermissionCheckResult_Coverage {
	if a < b {
		return a
	}
	return b
}

// mergeMatchedRules de-duplicates and deterministically orders the rules
// matched by the read and write checks (a READWRITE grant appears in both).
func mergeMatchedRules(ruleSets ...[]*pb.MatchedPermission) []*pb.MatchedPermission {
	var merged []*pb.MatchedPermission
	seen := make(map[string]struct{})
	for _, rules := range ruleSets {
		for _, rule := range rules {
			var permType int32
			if rule.Perm != nil {
				permType = int32(rule.Perm.PermType)
			}
			identity := rule.Role + "/" +
				string(rule.GetPerm().GetKey()) + "/" +
				string(rule.GetPerm().GetRangeEnd()) + "/" +
				strconv.Itoa(int(permType))
			if _, ok := seen[identity]; ok {
				continue
			}
			seen[identity] = struct{}{}
			merged = append(merged, rule)
		}
	}
	sort.Slice(merged, func(i, j int) bool {
		if merged[i].Role != merged[j].Role {
			return merged[i].Role < merged[j].Role
		}
		if c := compareBytes(merged[i].GetPerm().GetKey(), merged[j].GetPerm().GetKey()); c != 0 {
			return c < 0
		}
		return compareBytes(merged[i].GetPerm().GetRangeEnd(), merged[j].GetPerm().GetRangeEnd()) < 0
	})
	return merged
}

func denialReason(coverage pb.PermissionCheckResult_Coverage) string {
	switch coverage {
	case pb.PermissionCheckResult_PARTIAL:
		return "permission denied: granted permissions do not cover the whole requested key range"
	default:
		return "permission denied: no granted permission covers the requested key or range"
	}
}

func cloneBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	cp := make([]byte, len(b))
	copy(cp, b)
	return cp
}

func compareBytes(a, b []byte) int {
	la, lb := len(a), len(b)
	for i := 0; i < la && i < lb; i++ {
		if a[i] != b[i] {
			if a[i] < b[i] {
				return -1
			}
			return 1
		}
	}
	switch {
	case la < lb:
		return -1
	case la > lb:
		return 1
	default:
		return 0
	}
}

// prefixCheckInterval prepends the tenant prefix to a checked key/rangeEnd,
// emulating tenant (namespace) isolation. The semantics are identical to
// prefixInterval() in client/v3/namespace/util.go, including the handling of
// the open-ended range marker []byte{0}; it is duplicated here to keep the
// auth package free of clientv3 dependencies.
func prefixCheckInterval(prefix, key, rangeEnd []byte) (pfxKey, pfxRangeEnd []byte) {
	pfxKey = make([]byte, len(prefix)+len(key))
	copy(pfxKey[copy(pfxKey, prefix):], key)

	if len(rangeEnd) == 1 && rangeEnd[0] == 0 {
		// The edge of the keyspace: the prefixed upper bound is prefix+1.
		pfxRangeEnd = make([]byte, len(prefix))
		copy(pfxRangeEnd, prefix)
		ok := false
		for i := len(pfxRangeEnd) - 1; i >= 0; i-- {
			if pfxRangeEnd[i]++; pfxRangeEnd[i] != 0 {
				ok = true
				break
			}
		}
		if !ok {
			// 0xff..ff => 0x00
			pfxRangeEnd = []byte{0}
		}
	} else if len(rangeEnd) >= 1 {
		pfxRangeEnd = make([]byte, len(prefix)+len(rangeEnd))
		copy(pfxRangeEnd[copy(pfxRangeEnd, prefix):], rangeEnd)
	}

	return pfxKey, pfxRangeEnd
}

package spacemanager

import (
	"fmt"
	"sort"
	"strings"
)

// DiffKind 标识状态快照差异的分类。
type DiffKind string

const (
	// DiffNamespace 表示两个快照命名空间不同（不同命名空间不做键级比较）。
	DiffNamespace DiffKind = "namespace"
	// DiffDuplicateSpace 表示快照 Spaces 中存在重复空间键。
	DiffDuplicateSpace DiffKind = "duplicate_space"
	// DiffDuplicateMember 表示快照某空间 Members 中存在重复客户端 ID。
	DiffDuplicateMember DiffKind = "duplicate_member"
	// DiffDuplicateReverse 表示反向关系中存在重复的 (ClientID, SpaceKey)。
	DiffDuplicateReverse DiffKind = "duplicate_reverse"
	// DiffDuplicateParent 表示父子表中存在重复 Child。
	DiffDuplicateParent DiffKind = "duplicate_parent"
	// DiffDuplicateTombstone 表示墓碑表中存在重复 SpaceKey。
	DiffDuplicateTombstone DiffKind = "duplicate_tombstone"
	// DiffSpaceAdded 表示空间仅存在于 actual（新增）。
	DiffSpaceAdded DiffKind = "space_added"
	// DiffSpaceRemoved 表示空间仅存在于 expected（缺失）。
	DiffSpaceRemoved DiffKind = "space_removed"
	// DiffSpaceVersion 表示同一空间的存在与成员集合外，成员/删除版本不同。
	DiffSpaceVersion DiffKind = "space_version"
	// DiffMemberAdded 表示成员仅存在于 actual。
	DiffMemberAdded DiffKind = "member_added"
	// DiffMemberRemoved 表示成员仅存在于 expected。
	DiffMemberRemoved DiffKind = "member_removed"
	// DiffMemberToken 表示同一成员的 token 不同。
	DiffMemberToken DiffKind = "member_token"
	// DiffReverseAdded 表示反向关系仅存在于 actual。
	DiffReverseAdded DiffKind = "reverse_added"
	// DiffReverseRemoved 表示反向关系仅存在于 expected。
	DiffReverseRemoved DiffKind = "reverse_removed"
	// DiffReverseToken 表示同一反向关系的 token 不同。
	DiffReverseToken DiffKind = "reverse_token"
	// DiffParentAdded 表示父子链接仅存在于 actual。
	DiffParentAdded DiffKind = "parent_added"
	// DiffParentRemoved 表示父子链接仅存在于 expected。
	DiffParentRemoved DiffKind = "parent_removed"
	// DiffParentChanged 表示同一 Child 的 Parent 不同。
	DiffParentChanged DiffKind = "parent_changed"
	// DiffTombstoneAdded 表示墓碑仅存在于 actual。
	DiffTombstoneAdded DiffKind = "tombstone_added"
	// DiffTombstoneRemoved 表示墓碑仅存在于 expected。
	DiffTombstoneRemoved DiffKind = "tombstone_removed"
	// DiffTombstoneVersion 表示同一墓碑的版本不同。
	DiffTombstoneVersion DiffKind = "tombstone_version"
)

// DiffEntry 是一条确定性、可读的状态差异记录。
// Kind 决定实际使用的字段；其余字段为零值。
type DiffEntry struct {
	// Kind 差异类别，决定其余字段的有效性。
	Kind DiffKind
	// Namespace 差异所在命名空间。
	Namespace string
	// SpaceKey 空间键。
	SpaceKey string
	// ClientID 客户端 ID。
	ClientID int64
	// Child 子空间键。
	Child string
	// OldNamespace expected 侧命名空间。
	OldNamespace string
	// NewNamespace actual 侧命名空间。
	NewNamespace string
	// OldParent expected 侧父空间。
	OldParent string
	// NewParent actual 侧父空间。
	NewParent string
	// OldToken expected 侧成员令牌。
	OldToken uint64
	// NewToken actual 侧成员令牌。
	NewToken uint64
	// OldVersion expected 侧版本号。
	OldVersion uint64
	// NewVersion actual 侧版本号。
	NewVersion uint64
}

// String 返回单条差异的可读文本表示。
func (e DiffEntry) String() string {
	switch e.Kind {
	case DiffNamespace:
		return fmt.Sprintf("namespace: expected=%q actual=%q", e.OldNamespace, e.NewNamespace)
	case DiffDuplicateSpace:
		return fmt.Sprintf("duplicate space: namespace=%q space=%q versions=%d,%d", e.Namespace, e.SpaceKey, e.OldVersion, e.NewVersion)
	case DiffDuplicateMember:
		return fmt.Sprintf("duplicate member: namespace=%q space=%q client=%d tokens=%d,%d", e.Namespace, e.SpaceKey, e.ClientID, e.OldToken, e.NewToken)
	case DiffDuplicateReverse:
		return fmt.Sprintf("duplicate reverse: namespace=%q space=%q client=%d tokens=%d,%d", e.Namespace, e.SpaceKey, e.ClientID, e.OldToken, e.NewToken)
	case DiffDuplicateParent:
		return fmt.Sprintf("duplicate parent: namespace=%q child=%q parents=%q,%q", e.Namespace, e.Child, e.OldParent, e.NewParent)
	case DiffDuplicateTombstone:
		return fmt.Sprintf("duplicate tombstone: namespace=%q space=%q versions=%d,%d", e.Namespace, e.SpaceKey, e.OldVersion, e.NewVersion)
	case DiffSpaceAdded:
		return fmt.Sprintf("space added: namespace=%q space=%q version=%d", e.Namespace, e.SpaceKey, e.NewVersion)
	case DiffSpaceRemoved:
		return fmt.Sprintf("space removed: namespace=%q space=%q version=%d", e.Namespace, e.SpaceKey, e.OldVersion)
	case DiffSpaceVersion:
		return fmt.Sprintf("space version: namespace=%q space=%q versions=%d,%d", e.Namespace, e.SpaceKey, e.OldVersion, e.NewVersion)
	case DiffMemberAdded:
		return fmt.Sprintf("member added: namespace=%q space=%q client=%d token=%d", e.Namespace, e.SpaceKey, e.ClientID, e.NewToken)
	case DiffMemberRemoved:
		return fmt.Sprintf("member removed: namespace=%q space=%q client=%d token=%d", e.Namespace, e.SpaceKey, e.ClientID, e.OldToken)
	case DiffMemberToken:
		return fmt.Sprintf("member token: namespace=%q space=%q client=%d tokens=%d,%d", e.Namespace, e.SpaceKey, e.ClientID, e.OldToken, e.NewToken)
	case DiffReverseAdded:
		return fmt.Sprintf("reverse added: namespace=%q space=%q client=%d token=%d", e.Namespace, e.SpaceKey, e.ClientID, e.NewToken)
	case DiffReverseRemoved:
		return fmt.Sprintf("reverse removed: namespace=%q space=%q client=%d token=%d", e.Namespace, e.SpaceKey, e.ClientID, e.OldToken)
	case DiffReverseToken:
		return fmt.Sprintf("reverse token: namespace=%q space=%q client=%d tokens=%d,%d", e.Namespace, e.SpaceKey, e.ClientID, e.OldToken, e.NewToken)
	case DiffParentAdded:
		return fmt.Sprintf("parent added: namespace=%q child=%q parent=%q", e.Namespace, e.Child, e.NewParent)
	case DiffParentRemoved:
		return fmt.Sprintf("parent removed: namespace=%q child=%q parent=%q", e.Namespace, e.Child, e.OldParent)
	case DiffParentChanged:
		return fmt.Sprintf("parent changed: namespace=%q child=%q parents=%q,%q", e.Namespace, e.Child, e.OldParent, e.NewParent)
	case DiffTombstoneAdded:
		return fmt.Sprintf("tombstone added: namespace=%q space=%q version=%d", e.Namespace, e.SpaceKey, e.NewVersion)
	case DiffTombstoneRemoved:
		return fmt.Sprintf("tombstone removed: namespace=%q space=%q version=%d", e.Namespace, e.SpaceKey, e.OldVersion)
	case DiffTombstoneVersion:
		return fmt.Sprintf("tombstone version: namespace=%q space=%q versions=%d,%d", e.Namespace, e.SpaceKey, e.OldVersion, e.NewVersion)
	default:
		return fmt.Sprintf("unknown diff: kind=%q namespace=%q space=%q", e.Kind, e.Namespace, e.SpaceKey)
	}
}

// DiffResult 是确定性、可读的状态差异集合；空 Entries 表示相等。
type DiffResult struct {
	// Entries 确定性排序的差异条目；为空表示两侧相等。
	Entries []DiffEntry
}

// Equal 报告两侧状态是否完全一致。
func (r DiffResult) Equal() bool {
	return len(r.Entries) == 0
}

// String 返回可读差异文本；无差异时返回 "equal"。
func (r DiffResult) String() string {
	if len(r.Entries) == 0 {
		return "equal"
	}
	var b strings.Builder
	for i, entry := range r.Entries {
		if i > 0 {
			b.WriteByte('\n')
		}
		b.WriteString(entry.String())
	}
	return b.String()
}

// CompareStates 确定性比较 expected 与 actual 两个状态快照。
// 语义约定：
//   - 比较前不修改入参；输入顺序无关，空集合与 nil 等价；已登记空空间（Spaces 中存在
//     且 Members 为空）与未登记空间（Spaces 中缺失）仍按 SpaceAdded/SpaceRemoved 区分；
//   - 命名空间不同时仅返回 DiffNamespace，不进行跨命名空间键级比较（避免未注册空间与
//     已注册空间同名误判为相等）；
//   - 重复 SpaceKey/成员/反向关系/父子 Child/墓碑分别归类为 Duplicate 差异，并取排序后
//     首项继续做值比较，因此重复输入必然判为不相等且与输入排列无关；
//   - token 变化归类为 *Token 差异，空间/墓碑版本变化归类为 *Version 差异；
//   - Added 表示仅存在于 actual，Removed 表示仅存在于 expected；
//   - 比较为纯数据操作：内部捕获快照后不持锁、不执行回调，可安全在调用方锁外执行。
//   - 当两侧快照均为规范有序且相等时不会分配内存。
func CompareStates(expected, actual StateSnapshot) DiffResult {
	if expected.Namespace != actual.Namespace {
		return DiffResult{Entries: []DiffEntry{{
			Kind:         DiffNamespace,
			OldNamespace: expected.Namespace,
			NewNamespace: actual.Namespace,
		}}}
	}
	ns := expected.Namespace
	var entries []DiffEntry

	expectedSpaces, dupEntries := normalizeSpaces(expected.Spaces, ns)
	entries = append(entries, dupEntries...)
	actualSpaces, dupEntries := normalizeSpaces(actual.Spaces, ns)
	entries = append(entries, dupEntries...)
	entries = append(entries, compareCanonicalSpaces(expectedSpaces, actualSpaces, ns)...)

	expectedReverse, dupEntries := normalizeReverse(expected.Reverse, ns)
	entries = append(entries, dupEntries...)
	actualReverse, dupEntries := normalizeReverse(actual.Reverse, ns)
	entries = append(entries, dupEntries...)
	entries = append(entries, compareCanonicalReverse(expectedReverse, actualReverse, ns)...)

	expectedParents, dupEntries := normalizeParents(expected.Parents, ns)
	entries = append(entries, dupEntries...)
	actualParents, dupEntries := normalizeParents(actual.Parents, ns)
	entries = append(entries, dupEntries...)
	entries = append(entries, compareCanonicalParents(expectedParents, actualParents, ns)...)

	expectedTombstones, dupEntries := normalizeTombstones(expected.Tombstones, ns)
	entries = append(entries, dupEntries...)
	actualTombstones, dupEntries := normalizeTombstones(actual.Tombstones, ns)
	entries = append(entries, dupEntries...)
	entries = append(entries, compareCanonicalTombstones(expectedTombstones, actualTombstones, ns)...)

	if len(entries) == 0 {
		return DiffResult{}
	}
	return DiffResult{Entries: entries}
}

// spacesCanonical 判断空间快照是否已按 SpaceKey 严格有序无重复。
func spacesCanonical(in []SpaceSnapshot) bool {
	for i := range in {
		if i > 0 && in[i-1].SpaceKey >= in[i].SpaceKey {
			return false
		}
		members := in[i].Members
		for j := 1; j < len(members); j++ {
			if members[j-1].ClientID >= members[j].ClientID {
				return false
			}
		}
	}
	return true
}

// lessSpaceSnapshot 定义空间快照的确定性排序比较。
func lessSpaceSnapshot(a, b SpaceSnapshot) bool {
	if a.SpaceKey != b.SpaceKey {
		return a.SpaceKey < b.SpaceKey
	}
	if a.Version != b.Version {
		return a.Version < b.Version
	}
	if len(a.Members) != len(b.Members) {
		return len(a.Members) < len(b.Members)
	}
	for i := range a.Members {
		if a.Members[i].ClientID != b.Members[i].ClientID {
			return a.Members[i].ClientID < b.Members[i].ClientID
		}
		if a.Members[i].Token != b.Members[i].Token {
			return a.Members[i].Token < b.Members[i].Token
		}
	}
	return false
}

// normalizeSpaces 规范化空间快照并产出重复/顺序差异记录。
func normalizeSpaces(in []SpaceSnapshot, ns string) ([]SpaceSnapshot, []DiffEntry) {
	if spacesCanonical(in) {
		return in, nil
	}
	out := make([]SpaceSnapshot, len(in))
	copy(out, in)
	sort.Slice(out, func(i, j int) bool { return lessSpaceSnapshot(out[i], out[j]) })

	var diffs []DiffEntry
	unique := out[:0]
	for i := range out {
		if i > 0 && out[i].SpaceKey == out[i-1].SpaceKey {
			diffs = append(diffs, DiffEntry{
				Kind:       DiffDuplicateSpace,
				Namespace:  ns,
				SpaceKey:   out[i].SpaceKey,
				OldVersion: out[i-1].Version,
				NewVersion: out[i].Version,
			})
			continue
		}
		unique = append(unique, out[i])
	}
	for i := range unique {
		members := unique[i].Members
		if len(members) == 0 {
			unique[i].Members = nil
			continue
		}
		// 复制成员切片，避免排序/去重修改调用方快照。
		copied := make([]Member, len(members))
		copy(copied, members)
		sort.Slice(copied, func(a, b int) bool {
			if copied[a].ClientID != copied[b].ClientID {
				return copied[a].ClientID < copied[b].ClientID
			}
			return copied[a].Token < copied[b].Token
		})
		dedup := copied[:1]
		for j := 1; j < len(copied); j++ {
			if copied[j].ClientID == copied[j-1].ClientID {
				diffs = append(diffs, DiffEntry{
					Kind:      DiffDuplicateMember,
					Namespace: ns,
					SpaceKey:  unique[i].SpaceKey,
					ClientID:  copied[j].ClientID,
					OldToken:  copied[j-1].Token,
					NewToken:  copied[j].Token,
				})
				continue
			}
			dedup = append(dedup, copied[j])
		}
		unique[i].Members = dedup
	}
	return unique, diffs
}

// compareCanonicalSpaces 比较两个已规范化空间集合的增删与版本差异。
func compareCanonicalSpaces(expected, actual []SpaceSnapshot, ns string) []DiffEntry {
	var diffs []DiffEntry
	i, j := 0, 0
	for i < len(expected) && j < len(actual) {
		left, right := expected[i], actual[j]
		switch {
		case left.SpaceKey < right.SpaceKey:
			diffs = append(diffs, DiffEntry{Kind: DiffSpaceRemoved, Namespace: ns, SpaceKey: left.SpaceKey, OldVersion: left.Version})
			i++
		case left.SpaceKey > right.SpaceKey:
			diffs = append(diffs, DiffEntry{Kind: DiffSpaceAdded, Namespace: ns, SpaceKey: right.SpaceKey, NewVersion: right.Version})
			j++
		default:
			if left.Version != right.Version {
				diffs = append(diffs, DiffEntry{
					Kind:       DiffSpaceVersion,
					Namespace:  ns,
					SpaceKey:   left.SpaceKey,
					OldVersion: left.Version,
					NewVersion: right.Version,
				})
			}
			diffs = append(diffs, compareMembers(left.SpaceKey, left.Members, right.Members, ns)...)
			i++
			j++
		}
	}
	for ; i < len(expected); i++ {
		diffs = append(diffs, DiffEntry{Kind: DiffSpaceRemoved, Namespace: ns, SpaceKey: expected[i].SpaceKey, OldVersion: expected[i].Version})
	}
	for ; j < len(actual); j++ {
		diffs = append(diffs, DiffEntry{Kind: DiffSpaceAdded, Namespace: ns, SpaceKey: actual[j].SpaceKey, NewVersion: actual[j].Version})
	}
	return diffs
}

// compareMembers 比较同一空间成员集合的增删、令牌与版本差异。
func compareMembers(spaceKey string, expected, actual []Member, ns string) []DiffEntry {
	var diffs []DiffEntry
	i, j := 0, 0
	for i < len(expected) && j < len(actual) {
		left, right := expected[i], actual[j]
		switch {
		case left.ClientID < right.ClientID:
			diffs = append(diffs, DiffEntry{Kind: DiffMemberRemoved, Namespace: ns, SpaceKey: spaceKey, ClientID: left.ClientID, OldToken: left.Token})
			i++
		case left.ClientID > right.ClientID:
			diffs = append(diffs, DiffEntry{Kind: DiffMemberAdded, Namespace: ns, SpaceKey: spaceKey, ClientID: right.ClientID, NewToken: right.Token})
			j++
		default:
			if left.Token != right.Token {
				diffs = append(diffs, DiffEntry{
					Kind:      DiffMemberToken,
					Namespace: ns,
					SpaceKey:  spaceKey,
					ClientID:  left.ClientID,
					OldToken:  left.Token,
					NewToken:  right.Token,
				})
			}
			i++
			j++
		}
	}
	for ; i < len(expected); i++ {
		diffs = append(diffs, DiffEntry{Kind: DiffMemberRemoved, Namespace: ns, SpaceKey: spaceKey, ClientID: expected[i].ClientID, OldToken: expected[i].Token})
	}
	for ; j < len(actual); j++ {
		diffs = append(diffs, DiffEntry{Kind: DiffMemberAdded, Namespace: ns, SpaceKey: spaceKey, ClientID: actual[j].ClientID, NewToken: actual[j].Token})
	}
	return diffs
}

// reverseCanonical 判断客户端反向空间视图是否规范有序。
func reverseCanonical(in []ClientMemberships) bool {
	for i := range in {
		if i > 0 && in[i-1].ClientID >= in[i].ClientID {
			return false
		}
		spaces := in[i].Spaces
		for j := 1; j < len(spaces); j++ {
			if spaces[j-1].SpaceKey >= spaces[j].SpaceKey {
				return false
			}
		}
	}
	return true
}

// reversePair 是客户端反向空间关系的扁平化排序项。
type reversePair struct {
	clientID int64
	spaceKey string
	token    uint64
}

// normalizeReverse 规范化反向视图并产出重复/顺序差异记录。
func normalizeReverse(in []ClientMemberships, ns string) ([]ClientMemberships, []DiffEntry) {
	if reverseCanonical(in) {
		return in, nil
	}
	var pairs []reversePair
	for _, block := range in {
		for _, membership := range block.Spaces {
			pairs = append(pairs, reversePair{clientID: block.ClientID, spaceKey: membership.SpaceKey, token: membership.Token})
		}
	}
	sort.Slice(pairs, func(i, j int) bool {
		if pairs[i].clientID != pairs[j].clientID {
			return pairs[i].clientID < pairs[j].clientID
		}
		if pairs[i].spaceKey != pairs[j].spaceKey {
			return pairs[i].spaceKey < pairs[j].spaceKey
		}
		return pairs[i].token < pairs[j].token
	})
	var diffs []DiffEntry
	dedup := pairs[:0]
	for i := range pairs {
		if i > 0 && pairs[i].clientID == pairs[i-1].clientID && pairs[i].spaceKey == pairs[i-1].spaceKey {
			diffs = append(diffs, DiffEntry{
				Kind:      DiffDuplicateReverse,
				Namespace: ns,
				SpaceKey:  pairs[i].spaceKey,
				ClientID:  pairs[i].clientID,
				OldToken:  pairs[i-1].token,
				NewToken:  pairs[i].token,
			})
			continue
		}
		dedup = append(dedup, pairs[i])
	}
	if len(dedup) == 0 {
		return nil, diffs
	}
	out := make([]ClientMemberships, 0, len(dedup))
	for _, pair := range dedup {
		if len(out) == 0 || out[len(out)-1].ClientID != pair.clientID {
			out = append(out, ClientMemberships{
				ClientID: pair.clientID,
				Spaces:   []SpaceMembership{{SpaceKey: pair.spaceKey, Token: pair.token}},
			})
			continue
		}
		last := &out[len(out)-1]
		last.Spaces = append(last.Spaces, SpaceMembership{SpaceKey: pair.spaceKey, Token: pair.token})
	}
	return out, diffs
}

// compareCanonicalReverse 比较两个已规范化反向视图的差异。
func compareCanonicalReverse(expected, actual []ClientMemberships, ns string) []DiffEntry {
	var diffs []DiffEntry
	i, j := 0, 0
	for i < len(expected) && j < len(actual) {
		left, right := expected[i], actual[j]
		switch {
		case left.ClientID < right.ClientID:
			for _, membership := range left.Spaces {
				diffs = append(diffs, DiffEntry{Kind: DiffReverseRemoved, Namespace: ns, SpaceKey: membership.SpaceKey, ClientID: left.ClientID, OldToken: membership.Token})
			}
			i++
		case left.ClientID > right.ClientID:
			for _, membership := range right.Spaces {
				diffs = append(diffs, DiffEntry{Kind: DiffReverseAdded, Namespace: ns, SpaceKey: membership.SpaceKey, ClientID: right.ClientID, NewToken: membership.Token})
			}
			j++
		default:
			diffs = append(diffs, compareClientMemberships(left.ClientID, left.Spaces, right.Spaces, ns)...)
			i++
			j++
		}
	}
	for ; i < len(expected); i++ {
		for _, membership := range expected[i].Spaces {
			diffs = append(diffs, DiffEntry{Kind: DiffReverseRemoved, Namespace: ns, SpaceKey: membership.SpaceKey, ClientID: expected[i].ClientID, OldToken: membership.Token})
		}
	}
	for ; j < len(actual); j++ {
		for _, membership := range actual[j].Spaces {
			diffs = append(diffs, DiffEntry{Kind: DiffReverseAdded, Namespace: ns, SpaceKey: membership.SpaceKey, ClientID: actual[j].ClientID, NewToken: membership.Token})
		}
	}
	return diffs
}

// compareClientMemberships 比较单个客户端的空间关系增删与令牌差异。
func compareClientMemberships(clientID int64, expected, actual []SpaceMembership, ns string) []DiffEntry {
	var diffs []DiffEntry
	i, j := 0, 0
	for i < len(expected) && j < len(actual) {
		left, right := expected[i], actual[j]
		switch {
		case left.SpaceKey < right.SpaceKey:
			diffs = append(diffs, DiffEntry{Kind: DiffReverseRemoved, Namespace: ns, SpaceKey: left.SpaceKey, ClientID: clientID, OldToken: left.Token})
			i++
		case left.SpaceKey > right.SpaceKey:
			diffs = append(diffs, DiffEntry{Kind: DiffReverseAdded, Namespace: ns, SpaceKey: right.SpaceKey, ClientID: clientID, NewToken: right.Token})
			j++
		default:
			if left.Token != right.Token {
				diffs = append(diffs, DiffEntry{
					Kind:      DiffReverseToken,
					Namespace: ns,
					SpaceKey:  left.SpaceKey,
					ClientID:  clientID,
					OldToken:  left.Token,
					NewToken:  right.Token,
				})
			}
			i++
			j++
		}
	}
	for ; i < len(expected); i++ {
		diffs = append(diffs, DiffEntry{Kind: DiffReverseRemoved, Namespace: ns, SpaceKey: expected[i].SpaceKey, ClientID: clientID, OldToken: expected[i].Token})
	}
	for ; j < len(actual); j++ {
		diffs = append(diffs, DiffEntry{Kind: DiffReverseAdded, Namespace: ns, SpaceKey: actual[j].SpaceKey, ClientID: clientID, NewToken: actual[j].Token})
	}
	return diffs
}

// parentsCanonical 判断父链列表是否按 Child 严格有序无重复。
func parentsCanonical(in []ParentLink) bool {
	for i := 1; i < len(in); i++ {
		if in[i-1].Child >= in[i].Child {
			return false
		}
	}
	return true
}

// normalizeParents 规范化父链列表并产出重复/顺序差异记录。
func normalizeParents(in []ParentLink, ns string) ([]ParentLink, []DiffEntry) {
	if parentsCanonical(in) {
		return in, nil
	}
	out := make([]ParentLink, len(in))
	copy(out, in)
	sort.Slice(out, func(i, j int) bool {
		if out[i].Child != out[j].Child {
			return out[i].Child < out[j].Child
		}
		return out[i].Parent < out[j].Parent
	})
	var diffs []DiffEntry
	unique := out[:0]
	for i := range out {
		if i > 0 && out[i].Child == out[i-1].Child {
			diffs = append(diffs, DiffEntry{
				Kind:      DiffDuplicateParent,
				Namespace: ns,
				Child:     out[i].Child,
				OldParent: out[i-1].Parent,
				NewParent: out[i].Parent,
			})
			continue
		}
		unique = append(unique, out[i])
	}
	return unique, diffs
}

// compareCanonicalParents 比较两个已规范化父链集合的差异。
func compareCanonicalParents(expected, actual []ParentLink, ns string) []DiffEntry {
	var diffs []DiffEntry
	i, j := 0, 0
	for i < len(expected) && j < len(actual) {
		left, right := expected[i], actual[j]
		switch {
		case left.Child < right.Child:
			diffs = append(diffs, DiffEntry{Kind: DiffParentRemoved, Namespace: ns, Child: left.Child, OldParent: left.Parent})
			i++
		case left.Child > right.Child:
			diffs = append(diffs, DiffEntry{Kind: DiffParentAdded, Namespace: ns, Child: right.Child, NewParent: right.Parent})
			j++
		default:
			if left.Parent != right.Parent {
				diffs = append(diffs, DiffEntry{
					Kind:      DiffParentChanged,
					Namespace: ns,
					Child:     left.Child,
					OldParent: left.Parent,
					NewParent: right.Parent,
				})
			}
			i++
			j++
		}
	}
	for ; i < len(expected); i++ {
		diffs = append(diffs, DiffEntry{Kind: DiffParentRemoved, Namespace: ns, Child: expected[i].Child, OldParent: expected[i].Parent})
	}
	for ; j < len(actual); j++ {
		diffs = append(diffs, DiffEntry{Kind: DiffParentAdded, Namespace: ns, Child: actual[j].Child, NewParent: actual[j].Parent})
	}
	return diffs
}

// tombstonesCanonical 判断墓碑列表是否按 SpaceKey 严格有序无重复。
func tombstonesCanonical(in []Tombstone) bool {
	for i := 1; i < len(in); i++ {
		if in[i-1].SpaceKey >= in[i].SpaceKey {
			return false
		}
	}
	return true
}

// normalizeTombstones 规范化墓碑列表并产出重复/顺序差异记录。
func normalizeTombstones(in []Tombstone, ns string) ([]Tombstone, []DiffEntry) {
	if tombstonesCanonical(in) {
		return in, nil
	}
	out := make([]Tombstone, len(in))
	copy(out, in)
	sort.Slice(out, func(i, j int) bool {
		if out[i].SpaceKey != out[j].SpaceKey {
			return out[i].SpaceKey < out[j].SpaceKey
		}
		return out[i].Version < out[j].Version
	})
	var diffs []DiffEntry
	unique := out[:0]
	for i := range out {
		if i > 0 && out[i].SpaceKey == out[i-1].SpaceKey {
			diffs = append(diffs, DiffEntry{
				Kind:       DiffDuplicateTombstone,
				Namespace:  ns,
				SpaceKey:   out[i].SpaceKey,
				OldVersion: out[i-1].Version,
				NewVersion: out[i].Version,
			})
			continue
		}
		unique = append(unique, out[i])
	}
	return unique, diffs
}

// compareCanonicalTombstones 比较两个已规范化墓碑集合的版本差异。
func compareCanonicalTombstones(expected, actual []Tombstone, ns string) []DiffEntry {
	var diffs []DiffEntry
	i, j := 0, 0
	for i < len(expected) && j < len(actual) {
		left, right := expected[i], actual[j]
		switch {
		case left.SpaceKey < right.SpaceKey:
			diffs = append(diffs, DiffEntry{Kind: DiffTombstoneRemoved, Namespace: ns, SpaceKey: left.SpaceKey, OldVersion: left.Version})
			i++
		case left.SpaceKey > right.SpaceKey:
			diffs = append(diffs, DiffEntry{Kind: DiffTombstoneAdded, Namespace: ns, SpaceKey: right.SpaceKey, NewVersion: right.Version})
			j++
		default:
			if left.Version != right.Version {
				diffs = append(diffs, DiffEntry{
					Kind:       DiffTombstoneVersion,
					Namespace:  ns,
					SpaceKey:   left.SpaceKey,
					OldVersion: left.Version,
					NewVersion: right.Version,
				})
			}
			i++
			j++
		}
	}
	for ; i < len(expected); i++ {
		diffs = append(diffs, DiffEntry{Kind: DiffTombstoneRemoved, Namespace: ns, SpaceKey: expected[i].SpaceKey, OldVersion: expected[i].Version})
	}
	for ; j < len(actual); j++ {
		diffs = append(diffs, DiffEntry{Kind: DiffTombstoneAdded, Namespace: ns, SpaceKey: actual[j].SpaceKey, NewVersion: actual[j].Version})
	}
	return diffs
}

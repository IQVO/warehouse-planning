package mcp

import (
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Agentic Standard v2 (AS-1, ADR 0027): every tool this server registers
// declares exactly one authority level in its Meta under authorityMetaKey.
// The levels are the strings L1..L4: L1 reads facts, L2 is a pure
// recommendation, L3 mutates state, L4 is an autonomous write with no human
// gate. Every read tool here returns facts (stored or composed from stored
// registrations) and no tool recommends without writing, so there is no L2
// tool; NO ADR grants L4. Only the two levels in use are declared as
// constants -- the unused checker fails on dead ones.
const (
	// authorityMetaKey is the tools/list _meta key carrying a tool's level.
	authorityMetaKey = "com.warehouse/authority"
	// authorityL1 reads facts and changes nothing.
	authorityL1 = "L1"
	// authorityL3 mutates state; the caller is accountable.
	authorityL3 = "L3"
)

// authorityMeta is the Meta a tool registers to declare its authority level.
// The level is a declaration for callers and reviewers, not access control:
// the surface stays unauthenticated like REST (fleet-wide revert 2026-09-11).
func authorityMeta(level string) mcp.Meta { return mcp.Meta{authorityMetaKey: level} }

package ws

import (
	"sync"
	"testing"
)

func TestSpaceCoverageExtraJoinBranches(t *testing.T) {
	// Join with nil client RWMutex.
	s, _ := NewSpace("nil-mutex", nil)
	if err := s.Join(&Client{}); err == nil {
		t.Fatal("nil client mutex Join should error")
	}

	// Join initializes nil Clients map.
	nilClients := &Space{name: "nil-clients", spaceMutex: new(sync.RWMutex)}
	c1 := covNewClient(201, nil, nil)
	if err := nilClients.Join(c1); err != nil {
		t.Fatalf("Join with nil Clients: %v", err)
	}
	if nilClients.GetClients() == nil {
		t.Fatal("Clients map not initialized")
	}

	// Join detects membership in Client.Spaces before SpaceAuth.
	dupSpace, _ := NewSpace("dup-fast", nil)
	c2 := covNewClient(202, nil, nil)
	if err := dupSpace.Join(c2); err != nil {
		t.Fatal(err)
	}
	authCalls := 0
	dupSpace.SetSpaceAuth(func(*Client) bool { authCalls++; return true })
	if err := dupSpace.Join(c2); err == nil {
		t.Fatal("duplicate Join should error")
	}
	if authCalls != 0 {
		t.Fatalf("duplicate Join should not re-run SpaceAuth, calls=%d", authCalls)
	}

	// Join race: both pass pre-check, second sees c.Spaces duplicate inside lock.
	raceSpace, _ := NewSpace("race-dup", nil)
	c3 := covNewClient(203, nil, nil)
	ready := make(chan struct{}, 2)
	release := make(chan struct{})
	raceSpace.SetSpaceAuth(func(*Client) bool {
		ready <- struct{}{}
		<-release
		return true
	})
	errCh := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func() { errCh <- raceSpace.Join(c3) }()
	}
	<-ready
	<-ready
	close(release)
	var okCount, errCount int
	for i := 0; i < 2; i++ {
		if err := <-errCh; err == nil {
			okCount++
		} else {
			errCount++
		}
	}
	if okCount != 1 || errCount != 1 {
		t.Fatalf("concurrent Join results ok=%d err=%d", okCount, errCount)
	}

	// Join detects space deleted during SpaceAuth callback (inside lock check).
	deletedDuringAuth, _ := NewSpace("deleted-auth", nil)
	c4 := covNewClient(204, nil, nil)
	deletedDuringAuth.SetSpaceAuth(func(*Client) bool {
		deletedDuringAuth.markDeleted()
		return true
	})
	if err := deletedDuringAuth.Join(c4); err == nil {
		t.Fatal("Join should reject space deleted during auth")
	}

	// Join detects Space.Clients already contains ID while Client.Spaces does not.
	mismatch := &Space{name: "mismatch", spaceMutex: new(sync.RWMutex)}
	c5 := covNewClient(205, nil, nil)
	testSeedSpaceMember(mismatch, c5.ID, c5)
	if err := mismatch.Join(c5); err == nil {
		t.Fatal("Join should reject existing space-side membership")
	}

	// auth rejection on Join.
	joinAuthReject, _ := NewSpace("join-auth-reject", func(*Client) bool { return false })
	c6 := covNewClient(206, nil, nil)
	c6.SetAuth(true)
	if err := joinAuthReject.Join(c6); err == nil {
		t.Fatal("Join auth rejection should error")
	}

	// Join detects space deleted during auth callback inside lock.
	joinDeleted, _ := NewSpace("join-deleted", nil)
	c7 := covNewClient(207, nil, nil)
	joinDeleted.SetSpaceAuth(func(*Client) bool {
		joinDeleted.markDeleted()
		return true
	})
	if err := joinDeleted.Join(c7); err == nil {
		t.Fatal("Join should reject space deleted during auth")
	}
}

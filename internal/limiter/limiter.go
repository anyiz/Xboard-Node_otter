package limiter

import (
	"sync"

	"github.com/cedar2025/xboard-node/internal/model"
)

// Limiter stores users for bandwidth limits and detects removals.
type Limiter struct {
	mu    sync.RWMutex
	users map[int]model.UserSpec
}

func New() *Limiter {
	return &Limiter{
		users: make(map[int]model.UserSpec),
	}
}

// UpdateUsers refreshes the bandwidth settings and returns
// the IDs of users that were present before but are now removed.
func (l *Limiter) UpdateUsers(users []model.UserSpec) []int {
	l.mu.Lock()
	defer l.mu.Unlock()

	newUsers := make(map[int]model.UserSpec, len(users))
	for _, u := range users {
		newUsers[u.ID] = u
	}

	// Find removed users
	var removed []int
	for id := range l.users {
		if _, ok := newUsers[id]; !ok {
			removed = append(removed, id)
		}
	}

	l.users = newUsers

	return removed
}

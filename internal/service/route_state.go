package service

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/cedar2025/xboard-node/internal/nlog"
	"github.com/cedar2025/xboard-node/internal/panel"
)

type savedRoutes struct {
	Routes  []model.RouteRule   `json:"routes"`
	Library *panel.RouteLibrary `json:"route_library"`
}

func (s *Service) rejectRouteConfig(n *model.NodeSpec, err error) {
	s.routePending = nil
	s.metricsMu.Lock()
	defer s.metricsMu.Unlock()
	if n.RouteLibrary != nil || (s.appliedState.Config != nil && s.appliedState.Config.RouteLibrary != nil) {
		s.routeError = err.Error()
		s.lastConfigHash = ""
	}
}

func (s *Service) routeStatePath() string {
	key := fmt.Sprintf("%s|%s|%d|%s", s.cfg.InstanceID, s.cfg.Panel.URL, s.cfg.Panel.NodeID, s.kernel.Name())
	return filepath.Join(s.cfg.Kernel.ConfigDir, "route-library", fmt.Sprintf("last-good-%x.json", sha256.Sum256([]byte(key))))
}

func (s *Service) recordRoutes(n *model.NodeSpec, users []model.UserSpec) {
	previous := s.appliedState.Config
	s.metricsMu.Lock()
	s.appliedState.Config, s.appliedState.Users = n, users
	if s.routePending == nil || s.routePending == n {
		s.routeError = ""
		s.routePending = nil
	}
	s.metricsMu.Unlock()
	s.lastConfigHash = computeConfigHash(n)
	if (n.RouteLibrary == nil && (previous == nil || previous.RouteLibrary == nil)) || s.cfg == nil || s.cfg.Kernel.ConfigDir == "" {
		return
	}
	if err := s.saveRoutes(n); err != nil {
		nlog.Core().Warn("cannot persist last-good routes", "error", err)
	}
}

func (s *Service) saveRoutes(n *model.NodeSpec) error {
	dest := s.routeStatePath()
	if err := os.MkdirAll(filepath.Dir(dest), 0750); err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(dest), ".last-good-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	data, err := json.Marshal(savedRoutes{n.Routes, n.RouteLibrary})
	if err == nil {
		err = json.NewEncoder(f).Encode(routeSnapshot{Body: data, SHA256: fmt.Sprintf("%x", sha256.Sum256(data))})
	}
	if e := f.Close(); err == nil {
		err = e
	}
	if err != nil {
		return err
	}
	return os.Rename(f.Name(), dest)
}

type routeSnapshot struct {
	Body   json.RawMessage `json:"body"`
	SHA256 string          `json:"sha256"`
}

func (s *Service) restoreRoutes(request *model.NodeSpec, users []model.UserSpec) bool {
	if request.RouteLibrary == nil || s.cfg.Kernel.ConfigDir == "" {
		return false
	}
	b, err := os.ReadFile(s.routeStatePath())
	if err != nil {
		return false
	}
	var envelope routeSnapshot
	var saved savedRoutes
	if json.Unmarshal(b, &envelope) != nil || fmt.Sprintf("%x", sha256.Sum256(envelope.Body)) != envelope.SHA256 || json.Unmarshal(envelope.Body, &saved) != nil {
		return false
	}
	next := *request
	next.Routes, next.RouteLibrary = saved.Routes, saved.Library
	s.metricsMu.RLock()
	failure := s.routeError
	s.metricsMu.RUnlock()
	if !s.startKernel(&next, users) {
		return false
	}
	s.metricsMu.Lock()
	s.lastConfig = &next
	s.routeError = failure
	s.metricsMu.Unlock()
	s.routePending = request
	return true
}

package service

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"

	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/cedar2025/xboard-node/internal/nlog"
	"github.com/cedar2025/xboard-node/internal/panel"
	"github.com/cedar2025/xboard-node/internal/routelib"
)

type routeDownload struct {
	ref    panel.RouteLibrary
	cancel context.CancelFunc
}

type routeDownloadResult struct {
	job *routeDownload
	err error
}

func sameLibraryFiles(a, b *panel.RouteLibrary) bool {
	return a != nil && b != nil && a.Version == b.Version &&
		a.ManifestSHA256 == b.ManifestSHA256 && a.ManifestURL == b.ManifestURL
}

func sameDownload(a, b *panel.RouteLibrary) bool {
	return sameLibraryFiles(a, b) && a.Manual == b.Manual && a.ManualUpdateID == b.ManualUpdateID
}

func (s *Service) setManualStatus(id string, downloading bool, failure string) {
	s.metricsMu.Lock()
	defer s.metricsMu.Unlock()
	s.routeUpdateID = id
	s.routeDownloading = downloading
	s.routeError = failure
}

func (s *Service) markManualFailure(n *model.NodeSpec, err error) {
	if n.RouteLibrary == nil || !n.RouteLibrary.Manual {
		return
	}
	s.manualFailed = n
	s.setManualStatus(n.RouteLibrary.ManualUpdateID, false, err.Error())
}

// Apply compatible listener changes with the last accepted routes while files are unavailable.
func (s *Service) holdManualRoutes(request *model.NodeSpec) {
	s.routePending = request
	applied := s.appliedState.Config
	if applied == nil {
		return
	}
	// Protocol, transport, TLS, outbounds and routes may depend on one another.
	// Preserve the working listener configuration until the complete candidate is ready.
	next := *applied
	next.OptionalProxySource = request.OptionalProxySource
	next.KernelLogLevel = request.KernelLogLevel
	if !reflect.DeepEqual(&next, applied) && s.kernel.IsRunning() {
		if next.RouteLibrary != nil && !next.RouteLibrary.Manual {
			local := *next.RouteLibrary
			local.Manual = true
			local.ManualUpdateID = ""
			next.RouteLibrary = &local
		}
		if err := s.kernel.Reload(&next, s.lastUsers, s.cert.TLSCert()); err == nil {
			s.recordRoutes(&next, s.lastUsers)
			applied = &next
		} else {
			nlog.Core().Warn("cannot apply config with previous routes", "error", err)
		}
	}
	s.metricsMu.Lock()
	s.lastConfig = applied
	s.metricsMu.Unlock()
	s.lastConfigHash = computeConfigHash(applied)
}

// Authorization metadata alone does not change a running listener or rule table.
func (s *Service) ackUnchangedManualRoutes() bool {
	n, old := s.lastConfig, s.appliedState.Config
	if n.RouteLibrary == nil || !n.RouteLibrary.Manual || old == nil || !sameLibraryFiles(n.RouteLibrary, old.RouteLibrary) || n.RouteLibrary.Revision != old.RouteLibrary.Revision || !reflect.DeepEqual(s.lastUsers, s.appliedState.Users) {
		return false
	}
	copy := *n
	copy.RouteLibrary = old.RouteLibrary
	if !reflect.DeepEqual(&copy, old) {
		return false
	}
	s.recordRoutes(n, s.lastUsers)
	return true
}

func (s *Service) cancelRouteDownload() {
	if s.routeFetching != nil {
		s.routeFetching.cancel()
		s.routeFetching = nil
	}
}

func (s *Service) deferRouteDownload(ctx context.Context) bool {
	ref := s.lastConfig.RouteLibrary
	if ref != nil && ref.Manual {
		request := s.lastConfig
		waitForUsers := len(s.lastUsers) == 0 && s.cfg.Kernel.DevicePolicyRevision == ""
		// REST may supply config and users together; a WS bootstrap can deliver them separately.
		if !waitForUsers && !s.kernel.IsRunning() && s.appliedState.Config == nil && s.restoreRoutes(request, s.lastUsers) {
			s.metricsMu.Lock()
			s.lastConfig = request
			s.metricsMu.Unlock()
		}
		if s.manualFailed != nil && reflect.DeepEqual(s.manualFailed.RouteLibrary, ref) && reflect.DeepEqual(s.manualFailed.Routes, request.Routes) && ref.ManualUpdateID != "" {
			s.holdManualRoutes(request)
			return true
		}
		s.manualFailed = nil
		if sameDownload(ref, s.manualPrepared) {
			s.cancelRouteDownload()
			if !s.kernel.IsRunning() && waitForUsers {
				s.routePending = request
				s.setManualStatus(ref.ManualUpdateID, false, "route library verified; waiting for initial users to start the kernel")
				return true
			}
			return false
		}
		if s.routeDownloads == nil {
			s.routeDownloads = make(chan routeDownloadResult)
		}
		s.queueRouteDownload(ctx, request)
		return true
	}
	s.manualPrepared = nil
	s.manualFailed = nil
	if s.routeUpdateID != "" || s.routeDownloading {
		s.setManualStatus("", false, "")
	}
	if s.routeDownloads == nil {
		return false
	}
	if ref != nil && !sameLibraryFiles(ref, s.routeReady) {
		s.queueRouteDownload(ctx, s.lastConfig)
		return true
	}
	s.cancelRouteDownload()
	return false
}

func (s *Service) queueRouteDownload(ctx context.Context, request *model.NodeSpec) {
	if request.RouteLibrary.Manual && s.routePending == nil && s.appliedState.Config != nil && s.appliedState.Config.RouteLibrary == nil && s.cfg.Kernel.ConfigDir != "" {
		if err := s.saveRoutes(s.appliedState.Config); err != nil {
			nlog.Core().Warn("cannot persist prior routes", "error", err)
		}
	}
	s.routePending = request
	if request.RouteLibrary.Manual {
		s.holdManualRoutes(request)
	} else if applied := s.appliedState.Config; applied != nil {
		s.metricsMu.Lock()
		s.lastConfig = applied
		s.metricsMu.Unlock()
		s.lastConfigHash = computeConfigHash(applied)
	}
	if s.routeFetching != nil && sameDownload(request.RouteLibrary, &s.routeFetching.ref) {
		return
	}
	s.cancelRouteDownload()
	if request.RouteLibrary.Manual {
		s.setManualStatus(request.RouteLibrary.ManualUpdateID, request.RouteLibrary.ManualUpdateID != "", "")
	}
	downloadCtx, cancel := context.WithCancel(ctx)
	job := &routeDownload{ref: *request.RouteLibrary, cancel: cancel}
	s.routeFetching = job
	cfg := s.cfg.Kernel
	go func() {
		err := routelib.Prefetch(downloadCtx, cfg, &job.ref)
		select {
		case s.routeDownloads <- routeDownloadResult{job: job, err: err}:
		case <-downloadCtx.Done():
		}
	}()
}

func (s *Service) finishRouteDownload(ctx context.Context, result routeDownloadResult) {
	if s.routeFetching != result.job {
		return
	}
	s.cancelRouteDownload()
	if s.routePending == nil || !sameDownload(&result.job.ref, s.routePending.RouteLibrary) {
		return
	}
	if result.err != nil {
		if result.job.ref.Manual {
			s.markManualFailure(s.routePending, result.err)
		} else {
			s.metricsMu.Lock()
			s.routeError = result.err.Error()
			s.metricsMu.Unlock()
		}
		nlog.Core().Warn("route library download failed", "error", result.err)
		return
	}
	if result.job.ref.Manual {
		s.manualPrepared = &result.job.ref
	}
	s.routeReady = &result.job.ref
	s.metricsMu.Lock()
	s.lastConfig = s.routePending
	s.metricsMu.Unlock()
	s.applyChanges(ctx, true, false)
}

func (s *Service) syncUsersOnCurrentRoutes() {
	if !s.kernel.IsRunning() || reflect.DeepEqual(s.lastUsers, s.appliedState.Users) {
		return
	}
	if _, _, err := s.kernel.UpdateUsers(s.lastUsers); err != nil {
		s.restoreUserState(s.appliedState.Users, computeUserHash(s.appliedState.Users))
	} else {
		s.appliedState.Users = s.lastUsers
	}
}

type savedRoutes struct {
	Routes  []model.RouteRule   `json:"routes"`
	Library *panel.RouteLibrary `json:"route_library"`
}

func (s *Service) rejectRouteConfig(n *model.NodeSpec, err error) {
	s.cancelRouteDownload()
	s.markManualFailure(n, err)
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
		s.routeDownloading = false
		s.routeUpdateID = ""
		if n.RouteLibrary != nil && n.RouteLibrary.Manual {
			s.routeUpdateID = n.RouteLibrary.ManualUpdateID
		}
		s.routePending = nil
	}
	s.metricsMu.Unlock()
	s.lastConfigHash = computeConfigHash(n)
	s.routeReady = n.RouteLibrary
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
	ref := n.RouteLibrary
	if ref != nil && ref.ManualUpdateID != "" {
		snapshot := *ref
		snapshot.ManualUpdateID = ""
		ref = &snapshot
	}
	data, err := json.Marshal(savedRoutes{n.Routes, ref})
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
	if saved.Library != nil && request.RouteLibrary.Manual {
		saved.Library.Manual = true
		saved.Library.ManualUpdateID = ""
	}
	if saved.Library != nil && routelib.CheckCached(s.cfg.Kernel, saved.Library) != nil {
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

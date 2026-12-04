package routelib

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/caddyserver/certmagic"
	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/panel"
	"github.com/google/uuid"
)

func checkManualCache(cfg config.KernelConfig, ref *panel.RouteLibrary) error {
	err := CheckCached(cfg, ref)
	if errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("manual route library is not cached; waiting for update authorization")
	}
	return err
}

type downloadReceipt struct {
	Version     string
	ManifestURL string
	Digest      string
	Error       string
}

// The disk lock covers independent node processes. An interrupted owner leaves a
// receipt so reconnecting subscribers cannot spend the same authorization twice.
func manualPrefetch(ctx context.Context, cfg config.KernelConfig, ref *panel.RouteLibrary) error {
	if ref.ManualUpdateID == "" {
		return checkManualCache(cfg, ref)
	}
	id, err := uuid.Parse(ref.ManualUpdateID)
	if err != nil || id == uuid.Nil || len(ref.ManualUpdateID) != 36 {
		return fmt.Errorf("invalid route library manual update UUID")
	}
	root := cfg.RouteCacheDir
	if root == "" {
		root = cfg.ConfigDir
	}
	if root == "" {
		return fmt.Errorf("missing route library cache directory")
	}
	storage := certmagic.FileStorage{Path: filepath.Join(root, "route-library", "manual")}
	const lock = "download"
	if err := storage.Lock(ctx, lock); err != nil {
		return err
	}
	defer storage.Unlock(context.Background(), lock)
	if err := ctx.Err(); err != nil {
		return err
	}
	key := "requests/" + id.String() + ".json"
	receipt := downloadReceipt{Version: ref.Version, ManifestURL: ref.ManifestURL, Digest: ref.ManifestSHA256}
	data, err := storage.Load(ctx, key)
	if err == nil {
		var prior downloadReceipt
		if json.Unmarshal(data, &prior) != nil || prior.Version != receipt.Version || prior.ManifestURL != receipt.ManifestURL || prior.Digest != receipt.Digest {
			return fmt.Errorf("manual update UUID is already bound to another manifest or its receipt is invalid")
		}
		if prior.Error != "" {
			return errors.New(prior.Error)
		}
		return CheckCached(cfg, ref)
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	store := func(message string) error {
		receipt.Error = message
		b, err := json.Marshal(receipt)
		if err != nil {
			return err
		}
		return storage.Store(ctx, key, b)
	}
	if err := store("manual download interrupted; a new update ID is required"); err != nil {
		return err
	}
	// Once claimed, finish the bounded machine job even if its first local subscriber leaves.
	work, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*assetTimeout+manifestTimeout+time.Minute)
	defer cancel()
	_, _, err = loadAssets(work, cfg, ref, false)
	message := ""
	if err != nil {
		message = err.Error()
	}
	if writeErr := store(message); writeErr != nil {
		return fmt.Errorf("save manual download result: %w", writeErr)
	}
	return err
}

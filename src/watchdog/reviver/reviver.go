package reviver

import (
	"context"
	"fmt"
	"log/slog"
	"os/exec"
	"strings"
	"time"
)

const startTimeout = 30 * time.Second

// Docker revives containers with `docker start` through the host's docker socket
// (Docker-outside-of-Docker). It is only used to revive, never to detect failures.
// `docker start` on a running container does nothing, so reviving is idempotent.
type Docker struct{}

// Revive matches health.OnDown, so the leader passes it straight to health.NewMonitor.
func (Docker) Revive(name string) error {
	ctx, cancel := context.WithTimeout(context.Background(), startTimeout)
	defer cancel()

	output, err := exec.CommandContext(ctx, "docker", "start", name).CombinedOutput()
	if err != nil {
		return fmt.Errorf("docker start %s: %w: %s", name, err, strings.TrimSpace(string(output)))
	}
	slog.Info("Node revived", "node", name)
	return nil
}

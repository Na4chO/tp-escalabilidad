package docker

import (
	"context"
	"fmt"
	"os/exec"
	"strings"
	"time"
)

func Start(name string) error {
	return run("start", name)
}

func Kill(name string) error {
	return run("kill", name)
}

func run(command string, name string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	output, err := exec.CommandContext(ctx, "docker", command, name).CombinedOutput()
	if err != nil {
		return fmt.Errorf("docker %s %s: %w: %s", command, name, err, strings.TrimSpace(string(output)))
	}
	return nil
}

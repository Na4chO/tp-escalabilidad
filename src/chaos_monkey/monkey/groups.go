package monkey

import (
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Na4chO/tp-escalabilidad/common/health"
)

type group struct {
	name    string
	members []string
}

var seq atomic.Uint32

func groupName(target string) string {
	i := strings.LastIndex(target, "_")
	if i == -1 {
		return target
	}
	if _, err := strconv.Atoi(target[i+1:]); err != nil {
		return target
	}
	return target[:i]
}

func groupTargets(targets []string) []group {
	byName := map[string][]string{}
	for _, target := range targets {
		name := groupName(target)
		byName[name] = append(byName[name], target)
	}
	groups := make([]group, 0, len(byName))
	for name, members := range byName {
		slices.Sort(members)
		groups = append(groups, group{name: name, members: members})
	}
	slices.SortFunc(groups, func(a, b group) int { return strings.Compare(a.name, b.name) })
	return groups
}

func aliveMembers(g group, port int, timeout time.Duration) []string {
	alive := make([]bool, len(g.members))
	var wg sync.WaitGroup
	for i, member := range g.members {
		wg.Add(1)
		go func() {
			defer wg.Done()
			addr := net.JoinHostPort(member, strconv.Itoa(port))
			_, err := health.Check(addr, seq.Add(1), timeout)
			alive[i] = err == nil
		}()
	}
	wg.Wait()

	var result []string
	for i, member := range g.members {
		if alive[i] {
			result = append(result, member)
		}
	}
	return result
}

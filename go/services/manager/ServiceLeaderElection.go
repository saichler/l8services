// © 2025 Sharon Aicler (saichler@gmail.com)
//
// Layer 8 Ecosystem is licensed under the Apache License, Version 2.0.
// You may obtain a copy of the License at:
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package manager

import (
	"bytes"
	"context"
	"strconv"
	"sync"
	"time"

	"github.com/saichler/l8types/go/ifs"
)

// Election timing constants
const (
	electionTimeout  = 3 * time.Second // Time to wait for election responses
	heartbeatTimeout = 5 * time.Second // Time before leader is considered dead
	heartbeatPeriod  = 2 * time.Second // Interval between leader heartbeats
)

// electionState represents the current state of a node in the election process.
type electionState byte

const (
	idle      electionState = 0 // No election activity
	electing  electionState = 1 // Currently running an election
	isLeader  electionState = 2 // This node is the leader
	hasLeader electionState = 3 // Another node is the leader
)

// leaderInfo holds the election state and timing information for a service.
type leaderInfo struct {
	leaderUuid        string
	lastHeartbeat     time.Time
	state             electionState
	electionTimer     *time.Timer
	ctx               context.Context
	cancel            context.CancelFunc
	wg                sync.WaitGroup
	electionRunning   bool // Prevents concurrent elections
	heartbeatRunning  bool // Prevents concurrent heartbeat goroutines
	monitorRunning    bool // Prevents concurrent monitor goroutines
	mtx               sync.RWMutex
}

// LeaderElection manages distributed leader election using a bully algorithm.
// Each service can have its own leader, tracked separately by service key.
// Higher UUID values have higher priority in elections.
type LeaderElection struct {
	leaders        sync.Map // key: serviceKey string -> *leaderInfo
	serviceManager *ServiceManager
	ctx            context.Context
	cancel         context.CancelFunc
	wg             sync.WaitGroup
}

// NewLeaderElection creates a new LeaderElection instance with a cancellable context.
func NewLeaderElection(sm *ServiceManager) *LeaderElection {
	ctx, cancel := context.WithCancel(context.Background())
	return &LeaderElection{
		serviceManager: sm,
		ctx:            ctx,
		cancel:         cancel,
	}
}

// startElection initiates the bully election algorithm by multicasting an election
// request and waiting for responses from higher-priority nodes.
func (le *LeaderElection) startElection(serviceName string, serviceArea byte, vnic ifs.IVNic) {
	// Check if this node can participate in voting
	if !le.canVote(serviceName, serviceArea) {
		vnic.Resources().Logger().Debug("This node cannot vote for", serviceName, "area", serviceArea, "- skipping election")
		return
	}

	// Check global context
	if le.ctx.Err() != nil {
		return
	}

	key := makeServiceKey(serviceName, serviceArea)
	info := le.getOrCreateLeaderInfo(key)

	info.mtx.Lock()
	if info.state == electing || info.state == isLeader {
		vnic.Resources().Logger().Debug("Election already in progress or already leader for", serviceName, "area", serviceArea)
		info.mtx.Unlock()
		return
	}
	// Prevent concurrent elections
	if info.electionRunning {
		vnic.Resources().Logger().Debug("Election goroutine already running for", serviceName, "area", serviceArea)
		info.mtx.Unlock()
		return
	}
	info.state = electing
	info.electionRunning = true
	ctx := info.ctx
	info.mtx.Unlock()

	// Track goroutine
	le.wg.Add(1)
	info.wg.Add(1)
	defer func() {
		le.wg.Done()
		info.wg.Done()
		info.mtx.Lock()
		info.electionRunning = false
		info.mtx.Unlock()
	}()

	vnic.Resources().Logger().Debug("Starting election for", serviceName, "area", serviceArea)

	// Send election request to all nodes
	vnic.Multicast(serviceName, serviceArea, ifs.ElectionRequest, nil)

	vnic.Resources().Logger().Debug("Waiting", electionTimeout, "for election responses")

	// Wait for responses or context cancellation
	timer := time.NewTimer(electionTimeout)
	defer timer.Stop()

	info.mtx.Lock()
	info.electionTimer = timer
	info.mtx.Unlock()

	select {
	case <-timer.C:
		// Timeout - check if we should become leader
	case <-ctx.Done():
		vnic.Resources().Logger().Debug("Election cancelled for", serviceName, "area", serviceArea)
		return
	}

	info.mtx.Lock()
	currentState := info.state
	vnic.Resources().Logger().Debug("Election timeout elapsed, state:", currentState)

	if currentState == electing {
		// No higher-priority node responded, we are the leader
		localUuid := vnic.Resources().SysConfig().LocalUuid
		info.state = isLeader
		info.leaderUuid = localUuid
		info.mtx.Unlock()

		vnic.Resources().Logger().Debug("Elected as leader for", serviceName, "area", serviceArea)
		le.announce(serviceName, serviceArea, vnic)
		le.startHeartbeat(key, serviceName, serviceArea, vnic)
	} else {
		vnic.Resources().Logger().Debug("Not becoming leader, state changed to:", currentState)
		info.mtx.Unlock()
	}
}

// getLeaderInfo retrieves the leaderInfo for a service key, returning nil if not found.
func (le *LeaderElection) getLeaderInfo(key string) *leaderInfo {
	info, ok := le.leaders.Load(key)
	if !ok {
		return nil
	}
	return info.(*leaderInfo)
}

// getOrCreateLeaderInfo retrieves or creates a leaderInfo for a service key.
// Uses LoadOrStore for thread-safe concurrent access.
func (le *LeaderElection) getOrCreateLeaderInfo(key string) *leaderInfo {
	// Try to load existing info first
	if info, ok := le.leaders.Load(key); ok {
		return info.(*leaderInfo)
	}

	// Create new info
	ctx, cancel := context.WithCancel(le.ctx)
	newInfo := &leaderInfo{
		state:         idle,
		lastHeartbeat: time.Now(),
		ctx:           ctx,
		cancel:        cancel,
	}

	// Use LoadOrStore to handle concurrent creation attempts
	actual, _ := le.leaders.LoadOrStore(key, newInfo)
	actualInfo := actual.(*leaderInfo)

	// If we didn't win the race, cancel our context
	if actualInfo != newInfo {
		cancel()
	}

	return actualInfo
}

// announce tells the other instances and the vnets that this instance is the leader,
// so the vnets send the leader's messages to it.
func (le *LeaderElection) announce(serviceName string, serviceArea byte, vnic ifs.IVNic) {
	vnic.Multicast(serviceName, serviceArea, ifs.LeaderAnnouncement, nil)
	le.serviceManager.sendLeader(serviceName, serviceArea, vnic)
}

// StartElectionForService starts an election for a specific service asynchronously.
func (le *LeaderElection) StartElectionForService(serviceName string, serviceArea byte, vnic ifs.IVNic) {
	go le.startElection(serviceName, serviceArea, vnic)
}

// GetLeader returns the UUID of the current leader for a service, or empty string if none.
func (le *LeaderElection) GetLeader(serviceName string, serviceArea byte) string {
	key := makeServiceKey(serviceName, serviceArea)
	info := le.getLeaderInfo(key)
	if info == nil {
		return ""
	}

	info.mtx.RLock()
	defer info.mtx.RUnlock()

	if info.leaderUuid == "" {
		return ""
	}

	return info.leaderUuid
}

// IsLeader checks if the given UUID is the current leader for a service.
func (le *LeaderElection) IsLeader(serviceName string, serviceArea byte, uuid string) bool {
	key := makeServiceKey(serviceName, serviceArea)
	info := le.getLeaderInfo(key)
	if info == nil {
		return false
	}

	info.mtx.RLock()
	defer info.mtx.RUnlock()
	return info.leaderUuid == uuid && info.state == isLeader
}

// makeServiceKey creates a unique key by combining service name and area.
func makeServiceKey(serviceName string, serviceArea byte) string {
	buff := bytes.Buffer{}
	buff.WriteString(serviceName)
	buff.WriteString("-")
	buff.WriteString(strconv.Itoa(int(serviceArea)))
	return buff.String()
}

// canVote checks if this node can participate in voting for the given service or group.
// Service groups are always voters.
// For non-transactional stateful services, all peers are voters.
// For transactional services, the Voter() flag on TransactionConfig controls participation.
func (le *LeaderElection) canVote(serviceName string, serviceArea byte) bool {
	if le.serviceManager == nil {
		return false
	}

	handler, ok := le.serviceManager.services.get(serviceName, serviceArea)
	if !ok {
		// Check if serviceName is a group name — groups are always voters
		return le.isGroup(serviceName)
	}

	txConfig := handler.TransactionConfig()
	if txConfig == nil {
		return true
	}

	return txConfig.Voter()
}

// isGroup checks if the given name is a service group that any service maps to.
func (le *LeaderElection) isGroup(groupName string) bool {
	found := false
	le.serviceManager.serviceToGroup.Range(func(key, value interface{}) bool {
		if value.(string) == groupName {
			found = true
			return false
		}
		return true
	})
	return found
}

// Shutdown gracefully stops all leader election activities and waits for goroutines to exit
func (le *LeaderElection) Shutdown() {
	// Cancel global context to signal all goroutines to stop
	if le.cancel != nil {
		le.cancel()
	}

	// Cancel all per-service contexts and stop timers
	le.leaders.Range(func(key, value interface{}) bool {
		info := value.(*leaderInfo)
		info.mtx.Lock()
		if info.cancel != nil {
			info.cancel()
		}
		if info.electionTimer != nil {
			info.electionTimer.Stop()
		}
		info.mtx.Unlock()

		// Wait for this service's goroutines to finish
		info.wg.Wait()
		return true
	})

	// Wait for all global goroutines to complete
	le.wg.Wait()
}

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
	"time"

	"github.com/saichler/l8types/go/ifs"
)

// startHeartbeat begins periodic heartbeat multicasts to maintain leader status.
func (le *LeaderElection) startHeartbeat(key string, serviceName string, serviceArea byte, vnic ifs.IVNic) {
	info := le.getLeaderInfo(key)
	if info == nil {
		return
	}

	info.mtx.Lock()
	// Check if heartbeat is already running
	if info.heartbeatRunning {
		info.mtx.Unlock()
		return
	}
	info.heartbeatRunning = true
	ctx := info.ctx
	info.mtx.Unlock()

	// Check if context is still valid
	if ctx.Err() != nil {
		info.mtx.Lock()
		info.heartbeatRunning = false
		info.mtx.Unlock()
		return
	}

	// Track goroutine
	le.wg.Add(1)
	info.wg.Add(1)

	go func() {
		defer le.wg.Done()
		defer info.wg.Done()
		defer func() {
			info.mtx.Lock()
			info.heartbeatRunning = false
			info.mtx.Unlock()
		}()

		ticker := time.NewTicker(heartbeatPeriod)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				info.mtx.RLock()
				state := info.state
				info.mtx.RUnlock()

				if state != isLeader {
					return
				}

				vnic.Multicast(serviceName, serviceArea, ifs.LeaderHeartbeat, nil)
			case <-ctx.Done():
				return
			}
		}
	}()
}

// startHeartbeatMonitor watches for leader heartbeats and triggers election on timeout.
func (le *LeaderElection) startHeartbeatMonitor(key string, serviceName string, serviceArea byte, vnic ifs.IVNic) {
	info := le.getLeaderInfo(key)
	if info == nil {
		return
	}

	info.mtx.Lock()
	// Check if monitor is already running
	if info.monitorRunning {
		info.mtx.Unlock()
		return
	}
	info.monitorRunning = true
	ctx := info.ctx
	info.mtx.Unlock()

	// Check if context is still valid
	if ctx.Err() != nil {
		info.mtx.Lock()
		info.monitorRunning = false
		info.mtx.Unlock()
		return
	}

	// Track goroutine
	le.wg.Add(1)
	info.wg.Add(1)

	go func() {
		defer le.wg.Done()
		defer info.wg.Done()
		defer func() {
			info.mtx.Lock()
			info.monitorRunning = false
			info.mtx.Unlock()
		}()

		ticker := time.NewTicker(heartbeatTimeout)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				info.mtx.RLock()
				lastHb := info.lastHeartbeat
				state := info.state
				info.mtx.RUnlock()

				if state != hasLeader {
					return
				}

				if time.Since(lastHb) > heartbeatTimeout {
					vnic.Resources().Logger().Debug("Leader heartbeat timeout for", serviceName, "area", serviceArea)
					info.mtx.Lock()
					info.state = idle
					info.leaderUuid = ""
					info.mtx.Unlock()
					go le.startElection(serviceName, serviceArea, vnic)
					return
				}
			case <-ctx.Done():
				return
			}
		}
	}()
}

// stopTimers stops election timers and resets running flags to allow new goroutines.
func (le *LeaderElection) stopTimers(info *leaderInfo) {
	// Simplified version - only stop the election timer
	// Don't cancel contexts or wait for goroutines to avoid disrupting services
	info.mtx.Lock()
	defer info.mtx.Unlock()

	if info.electionTimer != nil {
		info.electionTimer.Stop()
		info.electionTimer = nil
	}

	// Reset running flags to allow new goroutines to start
	info.electionRunning = false
	info.heartbeatRunning = false
	info.monitorRunning = false
}

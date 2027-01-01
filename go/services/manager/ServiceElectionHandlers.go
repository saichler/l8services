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

// handleElection routes election-related messages to the appropriate handler
// based on the action type (request, response, announcement, heartbeat, etc.).
func (le *LeaderElection) handleElection(action ifs.Action, vnic ifs.IVNic, msg *ifs.Message) ifs.IElements {
	switch action {
	case ifs.ElectionRequest:
		return le.handleElectionRequest(vnic, msg)
	case ifs.ElectionResponse:
		return le.handleElectionResponse(vnic, msg)
	case ifs.LeaderAnnouncement:
		return le.handleLeaderAnnouncement(vnic, msg)
	case ifs.LeaderHeartbeat:
		return le.handleLeaderHeartbeat(vnic, msg)
	case ifs.LeaderQuery:
		return le.handleLeaderQuery(vnic, msg)
	case ifs.LeaderResign:
		return le.handleLeaderResign(vnic, msg)
	case ifs.LeaderChallenge:
		return le.handleLeaderChallenge(vnic, msg)
	}
	return nil
}

// handleElectionRequest processes an incoming election request from another node.
// If this node has higher priority (higher UUID), it responds and starts its own election.
func (le *LeaderElection) handleElectionRequest(vnic ifs.IVNic, msg *ifs.Message) ifs.IElements {
	localUuid := vnic.Resources().SysConfig().LocalUuid
	senderUuid := msg.Source()

	// Skip self-multicast
	if senderUuid == localUuid {
		return nil
	}

	vnic.Resources().Logger().Debug("Election request from", senderUuid, "for", msg.ServiceName(), "area", msg.ServiceArea(), "local:", localUuid)

	// Check if this node can participate in voting
	if !le.canVote(msg.ServiceName(), msg.ServiceArea()) {
		vnic.Resources().Logger().Debug("This node cannot vote for", msg.ServiceName(), "area", msg.ServiceArea())
		return nil
	}

	// If sender has lower priority (higher UUID), respond that we're still alive
	if senderUuid < localUuid {
		vnic.Resources().Logger().Debug("Responding to election request and starting own election")
		vnic.Unicast(senderUuid, msg.ServiceName(), msg.ServiceArea(), ifs.ElectionResponse, nil)
		// A leader has no election to run, it tells the sender that it is the leader
		if le.IsLeader(msg.ServiceName(), msg.ServiceArea(), localUuid) {
			le.announce(msg.ServiceName(), msg.ServiceArea(), vnic)
		} else {
			// Start our own election since we have higher priority
			go le.startElection(msg.ServiceName(), msg.ServiceArea(), vnic)
		}
	}

	return nil
}

// handleElectionResponse handles responses from higher-priority nodes,
// indicating this node should abort its election attempt.
func (le *LeaderElection) handleElectionResponse(vnic ifs.IVNic, msg *ifs.Message) ifs.IElements {
	key := makeServiceKey(msg.ServiceName(), msg.ServiceArea())
	info := le.getLeaderInfo(key)
	if info == nil {
		vnic.Resources().Logger().Debug("Election response received but no leader info for", msg.ServiceName(), "area", msg.ServiceArea())
		return nil
	}

	vnic.Resources().Logger().Debug("Election response from", msg.Source(), "for", msg.ServiceName(), "area", msg.ServiceArea())

	info.mtx.Lock()

	// If we're in an election and received a response, a higher-priority node exists
	if info.state == electing {
		vnic.Resources().Logger().Debug("Higher priority node exists, aborting election")
		info.state = hasLeader
		// Don't call timer.Stop() - just change state and the election goroutine will handle it
	}
	info.mtx.Unlock()

	return nil
}

// handleLeaderAnnouncement processes a leader announcement, updating local state
// and starting either heartbeat sending (if leader) or monitoring (if follower).
func (le *LeaderElection) handleLeaderAnnouncement(vnic ifs.IVNic, msg *ifs.Message) ifs.IElements {
	key := makeServiceKey(msg.ServiceName(), msg.ServiceArea())
	info := le.getOrCreateLeaderInfo(key)

	localUuid := vnic.Resources().SysConfig().LocalUuid
	senderUuid := msg.Source()

	vnic.Resources().Logger().Debug("Leader announcement from", senderUuid, "for", msg.ServiceName(), "area", msg.ServiceArea())

	info.mtx.Lock()
	lower := senderUuid < localUuid
	if lower && info.state == isLeader {
		// Keep the leadership, and announce again for the sender to follow
		info.mtx.Unlock()
		le.announce(msg.ServiceName(), msg.ServiceArea(), vnic)
		return nil
	}
	// A lower instance does not end our election, and our own announcement that
	// arrives after we started to follow a higher leader is out of date
	if (lower && info.state == electing) ||
		(senderUuid == localUuid && info.state == hasLeader && info.leaderUuid > localUuid) {
		info.mtx.Unlock()
		return nil
	}
	becameLeader := senderUuid == localUuid && info.state != isLeader
	// Accept the leader announcement
	info.leaderUuid = senderUuid
	info.lastHeartbeat = time.Now()

	if senderUuid == localUuid {
		vnic.Resources().Logger().Debug("I am the leader")
		info.state = isLeader
		info.mtx.Unlock()
		if becameLeader {
			le.serviceManager.sendLeader(msg.ServiceName(), msg.ServiceArea(), vnic)
		}
		// Don't stop timers here - let startHeartbeat handle it
		le.startHeartbeat(key, msg.ServiceName(), msg.ServiceArea(), vnic)
	} else {
		vnic.Resources().Logger().Debug("Following leader:", senderUuid)
		info.state = hasLeader
		info.mtx.Unlock()
		// Don't stop timers here - let startHeartbeatMonitor handle it
		le.startHeartbeatMonitor(key, msg.ServiceName(), msg.ServiceArea(), vnic)
	}

	vnic.Resources().Logger().Debug("Leader for", msg.ServiceName(), "area", msg.ServiceArea(), "is", senderUuid)
	return nil
}

// handleLeaderHeartbeat updates the last heartbeat timestamp from the leader,
// keeping the leader-follower relationship alive.
func (le *LeaderElection) handleLeaderHeartbeat(vnic ifs.IVNic, msg *ifs.Message) ifs.IElements {
	key := makeServiceKey(msg.ServiceName(), msg.ServiceArea())
	info := le.getLeaderInfo(key)
	if info == nil {
		return nil
	}

	localUuid := vnic.Resources().SysConfig().LocalUuid
	senderUuid := msg.Source()

	info.mtx.Lock()
	// A leader ignores a lower leader. Our own heartbeat can arrive after we stepped down.
	if (info.state == isLeader && senderUuid < localUuid) ||
		(info.state != isLeader && senderUuid == localUuid) {
		info.mtx.Unlock()
		return nil
	}
	stepDown := info.state == isLeader && senderUuid > localUuid
	if stepDown {
		info.state = hasLeader
	}
	info.leaderUuid = senderUuid
	info.lastHeartbeat = time.Now()
	info.mtx.Unlock()

	if stepDown {
		le.startHeartbeatMonitor(key, msg.ServiceName(), msg.ServiceArea(), vnic)
	}
	return nil
}

// handleLeaderQuery responds to leader queries by announcing if this node is the leader.
func (le *LeaderElection) handleLeaderQuery(vnic ifs.IVNic, msg *ifs.Message) ifs.IElements {
	// Check if this node can participate in voting
	if !le.canVote(msg.ServiceName(), msg.ServiceArea()) {
		return nil
	}

	key := makeServiceKey(msg.ServiceName(), msg.ServiceArea())
	info := le.getLeaderInfo(key)

	localUuid := vnic.Resources().SysConfig().LocalUuid
	if info != nil {
		info.mtx.RLock()
		leaderUuid := info.leaderUuid
		state := info.state
		info.mtx.RUnlock()

		if state == isLeader && leaderUuid == localUuid {
			// Respond that we are the leader
			vnic.Unicast(msg.Source(), msg.ServiceName(), msg.ServiceArea(), ifs.LeaderAnnouncement, nil)
		}
	}

	return nil
}

// handleLeaderResign handles a leader resignation, clearing the leader state
// and triggering a new election.
func (le *LeaderElection) handleLeaderResign(vnic ifs.IVNic, msg *ifs.Message) ifs.IElements {
	key := makeServiceKey(msg.ServiceName(), msg.ServiceArea())
	info := le.getLeaderInfo(key)

	if info != nil {
		shouldStopTimers := false
		info.mtx.Lock()
		if info.leaderUuid == msg.Source() {
			info.leaderUuid = ""
			info.state = idle
			shouldStopTimers = true
		}
		info.mtx.Unlock()

		if shouldStopTimers {
			le.stopTimers(info)
		}

		// Start new election
		go le.startElection(msg.ServiceName(), msg.ServiceArea(), vnic)
	}

	return nil
}

// handleLeaderChallenge runs all the elections again for a challenge from the vnet.
// For one service, it responds by sending a heartbeat if leader, or starting an
// election if no leader info exists.
func (le *LeaderElection) handleLeaderChallenge(vnic ifs.IVNic, msg *ifs.Message) ifs.IElements {
	// A challenge from the vnet is not for one service: a new vnet link is up
	if msg.ServiceName() == ifs.SysMsg {
		le.serviceManager.reElect()
		return nil
	}

	// Check if this node can participate in voting
	if !le.canVote(msg.ServiceName(), msg.ServiceArea()) {
		return nil
	}

	key := makeServiceKey(msg.ServiceName(), msg.ServiceArea())
	info := le.getLeaderInfo(key)

	localUuid := vnic.Resources().SysConfig().LocalUuid
	if info != nil {
		info.mtx.RLock()
		state := info.state
		info.mtx.RUnlock()

		if state == isLeader {
			// Respond with heartbeat to prove we're still the leader
			vnic.Multicast(msg.ServiceName(), msg.ServiceArea(), ifs.LeaderHeartbeat, nil)
		}
	} else if vnic.Resources().SysConfig().LocalUuid == localUuid {
		// No leader info, start election
		go le.startElection(msg.ServiceName(), msg.ServiceArea(), vnic)
	}

	return nil
}
